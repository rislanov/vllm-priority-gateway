"""Exercise the offline schema 7 -> 8 boundary in a disposable PostgreSQL cluster."""
import base64
import csv
import hmac
import io
import json
import os
from pathlib import Path
import select
import signal
import socket
import uuid
import subprocess as sp
import tempfile
import time
import urllib.request
from contextlib import contextmanager

GO = os.getenv("GO", "go")
TIMEOUT = int(os.getenv("UPGRADE_TIMEOUT", "180"))
RELEASE = "4633489e85fbd3a7d34b3383227cd844dd57d354"  # v0.7.0
SCHEMA8 = "0b858cf6d295562268e49cd474776f30747cf7c6"  # v0.9.0
PREVIOUS = "b97bd36f578341f08e5396be1dac5a551fd9b73e"  # parent of #73
SECRET = "x" * 32
KEY = "llmgw_" + "a" * 43
ADMIN = "Basic " + base64.b64encode(b"operator:upgrade-test-only").decode()
VERIFY = Path(__file__).with_name("verify-analytics-upgrade.sql").read_text()
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def equal(actual, expected):
    if actual != expected:
        raise RuntimeError(f"expected {expected!r}, got {actual!r}")


def run(*args, **kwargs):
    return sp.check_output(args, text=True, timeout=TIMEOUT, **kwargs).strip()


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


def wait(check, timeout=30):
    end = time.monotonic() + timeout
    while not check():
        if time.monotonic() >= end:
            raise TimeoutError(check)
        time.sleep(0.1)


@contextmanager
def process(*args, **kwargs):
    with sp.Popen(args, **kwargs) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(15)
                except sp.TimeoutExpired:
                    child.kill()
                    raise


class Cluster:
    def __init__(self, container):
        self.exec = ["docker", "exec", "-i", container]
        self.port = run("docker", "port", container, "5432/tcp").split(":")[-1]
        self.db = "original"
        self.policy = None

    def psql(self):
        return [*self.exec, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", self.db]

    def sql(self, query):
        return run(*self.psql(), input=query)

    def ledger(self):
        return self.sql("""SELECT md5(string_agg(md5(r::text), '' ORDER BY id)) FROM usage_requests r""")

    def schema(self, version):
        equal(self.sql("SELECT version,dirty FROM schema_migrations"), f"{version}|f")

    def expect_rejection(self, setup, reason):
        result = sp.run(self.psql(), input=setup + VERIFY, text=True, capture_output=True, timeout=TIMEOUT)
        if not result.returncode or reason not in result.stderr:
            raise RuntimeError(f"expected {reason}, got {result.stderr}")

    def restore(self, name):
        run(*self.exec, "createdb", "-U", "postgres", name)
        run(*self.exec, "pg_restore", "-U", "postgres", "-e", "-d", name, "/tmp/backup")
        self.db = name
        self.schema(7)

    @contextmanager
    def gateway(self, binary, retention="0", verify=False):
        host = address()
        env = {k: v for k, v in os.environ.items() if not k.startswith("LLMGW_")}
        env.update(LLMGW_DATABASE_DRIVER="postgres",
                   LLMGW_DATABASE_URL=f"postgres://postgres:test@127.0.0.1:{self.port}/{self.db}?sslmode=disable",
                   LLMGW_ADMIN_USERNAME="operator", LLMGW_ADMIN_PASSWORD="upgrade-test-only",
                   LLMGW_API_KEY_HMAC_SECRET=SECRET, LLMGW_LISTEN_ADDRESS=host,
                   LLMGW_COORDINATION_RESET_ON_START="false", LLMGW_ANALYTICS_RETENTION=retention)
        args = []
        if verify:
            args = ["serve", "--schema=verify"]
            env["LLMGW_DATABASE_URL"] = f"postgres://runtime:test@127.0.0.1:{self.port}/{self.db}?sslmode=disable"
            env["LLMGW_DATABASE_LISTEN_URL"] = env["LLMGW_DATABASE_URL"] + "&application_name=test_listen"
        with tempfile.TemporaryFile(mode="w+") as log:
            with process(binary, *args, env=env, stdout=log, stderr=sp.STDOUT) as child:
                try:
                    yield child, "http://" + host, log
                except Exception:
                    log.seek(0)
                    print(log.read()[-1500:])
                    raise

    @contextmanager
    def serving(self, binary, retention="0", verify=False):
        with self.gateway(binary, retention, verify) as (child, url, _):
            def ready():
                if child.poll() is not None:
                    raise RuntimeError(f"{binary} exited before readiness")
                try:
                    with HTTP.open(url + "/coordination-readyz", timeout=2):
                        return True
                except OSError:
                    return False

            wait(ready, TIMEOUT)
            policy = self.sql("""SELECT DISTINCT coordination_contract_version,encode(policy_fingerprint,'hex')
                                  FROM coordination_replicas WHERE heartbeat_expires_at > now()""")
            equal(policy.split("|")[0], "4")
            equal(len(policy.split("|")), 2)
            if self.policy is None:
                self.policy = policy
            equal(policy, self.policy)
            yield url
            equal(child.poll(), None)
        equal(child.returncode, 0)

    def refused(self, binary):
        with self.gateway(binary) as (child, _, log):
            if child.wait(15) <= 0:
                raise RuntimeError("expected migration refusal")
            log.seek(0)
            if "apply PostgreSQL migrations" not in log.read():
                raise RuntimeError("unexpected startup error")

    def migrate(self, binary, refusal=None):
        env = {k: v for k, v in os.environ.items() if not k.startswith("LLMGW_")}
        env["LLMGW_DATABASE_MIGRATION_URL"] = f"postgres://postgres:test@127.0.0.1:{self.port}/{self.db}?sslmode=disable"
        result = sp.run([binary, "migrate"], env=env, text=True, capture_output=True, timeout=TIMEOUT)
        if refusal:
            if result.returncode != 1 or refusal not in result.stderr:
                raise RuntimeError(f"expected migration refusal: {refusal}, got {result.stderr}")
            return
        if result.returncode or "version=8 dirty=false" not in result.stdout:
            raise RuntimeError(f"migrate failed: {result.stderr}")
        self.schema(8)
        self.offline()

    def offline(self):
        equal(self.sql("SELECT count(*) FROM coordination_replicas WHERE heartbeat_expires_at > now()"), "0")


def build(tmp):
    for name, ref in [("release", RELEASE), ("previous", PREVIOUS), ("schema8", SCHEMA8)]:
        src = tmp / (name + "-src")
        src.mkdir()
        run("git", "archive", "-o", tmp / "src.tar", ref)
        run("tar", "xf", tmp / "src.tar", "-C", src)
        run(GO, "build", "-o", tmp / name, "./cmd/gateway", cwd=src)
    for cmd in ("gateway", "fake-vllm"):
        run(GO, "build", "-o", tmp / cmd, "./cmd/" + cmd)


def infer(url):
    def ready():
        try:
            with HTTP.open(url + "/inference-readyz", timeout=2):
                pass
            req = urllib.request.Request(url + "/admin/api/status", headers={"Authorization": ADMIN})
            with HTTP.open(req, timeout=2) as response:
                return json.load(response)["pools"][0]["runtime"]["AvailableBackends"] == 1
        except OSError:
            return False

    wait(ready)
    req = urllib.request.Request(url + "/v1/chat/completions",
                                 b'{"model":"test","messages":[{"role":"user","content":"hi"}]}',
                                 {"Authorization": "Bearer " + KEY, "Content-Type": "application/json"})
    with HTTP.open(req, timeout=10) as response:
        equal(response.status, 200)


def seed(pg, upstream, rows):
    digest = hmac.digest(SECRET.encode(), KEY.encode(), "sha256").hex()
    pg.sql(f"""
        INSERT INTO clients(name,enabled,priority_class,vllm_priority,max_concurrency,created_at,updated_at)
            VALUES ('test',true,'normal',0,10,now(),now());
        INSERT INTO api_keys(client_id,prefix,secret_hash,created_at)
            VALUES (1,'{KEY[:12]}',decode('{digest}','hex'),now());
        INSERT INTO model_pools(public_model_name,upstream_model_name,enabled,created_at,updated_at)
            VALUES ('test','fake-model',true,now(),now());
        INSERT INTO client_model_access VALUES (1,1,true);
        INSERT INTO backends(model_pool_id,name,base_url,enabled,draining,capacity_hint,running_soft_limit,created_at,updated_at)
            VALUES (1,'fake','http://{upstream}',true,false,1,10,now(),now());
        UPDATE config_meta SET revision=revision+1;
        INSERT INTO usage_requests(occurred_at,request_id,client_id,client_name,model_pool_id,model_name,
            backend_name,http_status,duration_ms,retry_count,disconnected,usage_available,input_tokens,output_tokens)
        SELECT now()-interval '2 days', 'bulk-'||i, 100+i%100, 'bulk', 100+i%7,'bulk',
               'fake',200,1,0,false,true,10,3 FROM generate_series(1,{rows}) i;
        INSERT INTO usage_requests(occurred_at,request_id,client_id,client_name,model_pool_id,model_name,
            backend_name,http_status,duration_ms,retry_count,disconnected,usage_available,input_tokens,output_tokens,cache_read_tokens)
        SELECT t::timestamptz,r,42,n,42,'model','fake',200,1,0,false,a,i,o,c FROM (VALUES
            ('2020-01-02T00:00:00Z','after','new',true,5,2,0),
            ('2020-01-01T23:59:59.999999Z','late','old',true,7,3,4),
            ('2020-01-01T23:00:00Z','unknown','old',false,NULL,NULL,NULL),
            ('2020-01-02T01:00:00Z','after','duplicate',true,100,100,99)
        ) v(t,r,n,a,i,o,c) ON CONFLICT(request_id) DO NOTHING;
    """)


def check_history(url, cleaned=False):
    def get(path):
        window = "?from=2020-01-01T00:00:00Z&to=2020-01-03T00:00:00Z"
        req = urllib.request.Request(url + "/admin/api/analytics" + path + window,
                                     headers={"Authorization": ADMIN})
        with HTTP.open(req, timeout=10) as response:
            return response.read().decode()

    data = json.loads(get(""))
    equal([data["summary"][k] for k in ("requestCount", "meteredRequestCount", "inputTokens",
                                        "outputTokens", "cacheReadTokens")], [3, 2, 12, 5, 4])
    equal([(p["bucketStart"][:10], p["requestCount"]) for p in data["series"] if p["requestCount"]],
          [("2020-01-01", 2), ("2020-01-02", 1)])
    equal(data["breakdown"][0]["clientName"], "new")
    equal(data["breakdown"][0]["modelName"], "model")
    ids = [] if cleaned else ["after", "late", "unknown"]
    equal([r["requestId"] for r in json.loads(get("/requests"))["requests"]], ids)
    equal([r["request_id"] for r in csv.DictReader(io.StringIO(get("/export.csv")))], ids[::-1])


def read_line(child):
    if not select.select([child.stdout], [], [], 15)[0]:
        raise TimeoutError("psql barrier")
    return child.stdout.readline()


@contextmanager
def blocked(pg, candidate):
    # Queue the migration behind a harmless writer lock. No old gateway is running.
    with process(*pg.psql(), stdin=sp.PIPE, stdout=sp.PIPE, text=True) as barrier:
        barrier.stdin.write("BEGIN; LOCK usage_requests IN ROW EXCLUSIVE MODE; SELECT 'held';\n")
        barrier.stdin.flush()
        equal(read_line(barrier).strip(), "held")
        with pg.gateway(candidate) as (child, url, log):
            waiting = """SELECT pid FROM pg_locks WHERE relation='usage_requests'::regclass
                         AND mode='ShareLock' AND NOT granted"""
            wait(lambda: pg.sql(waiting) != "")
            equal(child.poll(), None)
            with socket.socket() as probe:
                probe.settimeout(1)
                if probe.connect_ex(("127.0.0.1", int(url.split(":")[-1]))) == 0:
                    raise RuntimeError("listener opened before migration completed")
            pg.offline()
            yield child, barrier, waiting, log


def interrupt(pg, candidate):
    with blocked(pg, candidate) as (child, _, waiting, log):
        equal(pg.sql(f"SELECT pg_terminate_backend(pid) FROM ({waiting}) migration"), "t")
        if child.wait(15) <= 0:
            raise RuntimeError("interrupted migration succeeded")
        log.seek(0)
        if "apply PostgreSQL migrations" not in log.read():
            raise RuntimeError("unexpected failure")
    equal(pg.sql("SELECT version,dirty FROM schema_migrations"), "8|t")
    pg.expect_rejection("", "expected clean schema 8")
    pg.refused(candidate)


def measure(pg, candidate):
    # A second writer queues behind SHARE. Measure from barrier release until
    # writer admission on the server clock, including lock handoff overhead.
    with blocked(pg, candidate) as (child, barrier, _, log):
        with process(*pg.psql(), stdin=sp.PIPE, stdout=sp.PIPE, text=True) as writer:
            writer.stdin.write(f"SET lock_timeout='{TIMEOUT}s'; BEGIN; LOCK usage_requests IN ROW EXCLUSIVE MODE;"
                               "SELECT extract(epoch FROM clock_timestamp()); ROLLBACK;\n")
            writer.stdin.close()
            wait(lambda: pg.sql("""SELECT count(*) FROM pg_locks WHERE relation='usage_requests'::regclass
                                  AND mode='RowExclusiveLock' AND NOT granted""") == "1")
            barrier.stdin.write("SELECT extract(epoch FROM clock_timestamp()); COMMIT;\n")
            barrier.stdin.flush()
            start = float(read_line(barrier))
            equal(writer.wait(TIMEOUT + 5), 0)
            elapsed = float(writer.stdout.readline()) - start
            print(f"writer lock wait after release {elapsed:.3f}s", flush=True)
            equal(child.poll(), None)
            wait(lambda: pg.sql("SELECT count(*) FROM coordination_replicas WHERE heartbeat_expires_at>now()") == "1")
            pg.schema(8)
    equal(child.returncode, 0)
    pg.offline()


def split_upgrade(pg, tmp, ledger):
    candidate = tmp / "gateway"
    pg.restore("split")
    with pg.serving(tmp / "release"):
        pg.migrate(candidate, refusal="live gateway registrations")
        pg.schema(7)
    pg.offline()
    pg.sql("""CREATE ROLE runtime LOGIN PASSWORD 'test';
              GRANT SELECT ON schema_migrations TO runtime""")
    with pg.gateway(candidate, verify=True) as (child, _, log):
        equal(child.wait(15), 1)
        log.seek(0)
        if "schema version 7, expected 8" not in log.read():
            raise RuntimeError("verify did not reject schema 7")
    pg.schema(7)
    pg.migrate(candidate)
    pg.migrate(candidate)
    equal(pg.ledger(), ledger)
    pg.sql(VERIFY)
    pg.sql("""GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO runtime;
              REVOKE INSERT, UPDATE, DELETE ON schema_migrations FROM runtime;
              GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO runtime""")
    # A released auto-migrating peer and the verify-only server must coexist.
    with pg.serving(candidate, verify=True) as url:
        wait(lambda: pg.sql("""SELECT count(*) FROM pg_stat_activity
                               WHERE datname=current_database() AND usename='runtime'
                                 AND application_name='test_listen' AND query LIKE 'LISTEN %'""") == "2")
        with pg.serving(tmp / "schema8") as peer:
            infer(url)
            infer(peer)
    pg.offline()
    pg.sql(VERIFY)
    print("split migration and mixed schema 8 serving passed", flush=True)


def qualify(pg, tmp, upstream, rows):
    release, previous, candidate = tmp / "release", tmp / "previous", tmp / "gateway"
    with pg.serving(release):
        pg.schema(7)
    seed(pg, upstream, rows)
    with pg.serving(release) as first, pg.serving(previous) as second:
        for url in (first, second, first):
            infer(url)
    pg.offline()
    equal(pg.sql("SELECT count(*) FROM usage_requests"), str(rows + 6))
    print("schema 7 writers passed", pg.policy, flush=True)
    ledger = pg.ledger()
    run(*pg.exec, "pg_dump", "-Fc", "-U", "postgres", "-f", "/tmp/backup", pg.db)
    pg.restore("rehearsal")
    equal(pg.ledger(), ledger)
    with pg.serving(previous):
        pg.schema(7)
    pg.offline()
    interrupt(pg, candidate)
    pg.migrate(candidate, refusal="is dirty")
    split_upgrade(pg, tmp, ledger)
    pg.db = "original"
    for attempt in range(2):
        if attempt:
            pg.restore("rollback")
            equal(pg.ledger(), ledger)
            with pg.serving(release) as url:
                infer(url)
            pg.offline()
            ledger = pg.ledger()
        else:
            measure(pg, candidate)
            # Shadow the real totals for this psql session only.
            pg.expect_rejection("CREATE TEMP TABLE usage_daily AS SELECT * FROM public.usage_daily "
                                "WHERE client_id <> 42;\n", "daily totals differ")
            pg.expect_rejection("CREATE TEMP TABLE usage_clients AS SELECT * FROM public.usage_clients "
                                "WHERE client_id <> 42;\n", "dimensions differ")
        start = time.monotonic()
        with pg.serving(candidate) as url:
            phase = "re-upgrade" if attempt else "restart"
            print(f"schema 8 {phase} ready in {time.monotonic()-start:.3f}s", flush=True)
            pg.schema(8)
            equal(pg.sql("SELECT count(*) FROM usage_requests"), str(rows + 6 + attempt))
            equal(pg.ledger(), ledger)
            pg.sql(VERIFY)
            check_history(url)
            infer(url)
        pg.offline()
        pg.sql(VERIFY)
        equal(pg.sql("SELECT sum(request_count) FROM usage_daily"), str(rows + 7 + attempt))
        for old in (release, previous):
            pg.refused(old)
            pg.schema(8)
        with pg.serving(candidate, "720h") as url:
            wait(lambda: pg.sql("SELECT count(*) FROM usage_requests") == str(rows + 4 + attempt))
            pg.expect_rejection("", "before detail cleanup")
            check_history(url, cleaned=True)
            equal(pg.sql("SELECT sum(request_count) FROM usage_daily"), str(rows + 7 + attempt))
        pg.offline()


def main():
    rows = int(os.getenv("UPGRADE_ROWS", "100000"))
    if TIMEOUT < 1:
        raise ValueError("UPGRADE_TIMEOUT must be positive")
    if rows < 1:
        raise ValueError("UPGRADE_ROWS must be positive")
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        build(tmp)
        upstream = address()
        with process(tmp / "fake-vllm", "-listen", upstream):
            container = "llmgw-upgrade-" + uuid.uuid4().hex
            try:
                run("docker", "run", "-d", "--rm", "--name", container, "-p", "127.0.0.1::5432",
                    "-e", "POSTGRES_PASSWORD=test", "-e", "POSTGRES_DB=original", "postgres:16-alpine")
                pg = Cluster(container)
                wait(lambda: sp.call([*pg.exec, "pg_isready", "-h", "127.0.0.1", "-U", "postgres",
                                      "-d", pg.db], stdout=sp.DEVNULL, timeout=5) == 0)
                qualify(pg, tmp, upstream, rows)
            finally:
                sp.run(["docker", "rm", "-f", container], stdout=sp.DEVNULL, timeout=30, check=True)
    print(f"PASS offline upgrade, restore and re-upgrade with {rows} bulk rows")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    main()
