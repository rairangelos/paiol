"""Mede o que os usuários sentem enquanto o Porão move arquivos.

Simula um SSD (500 MB/s) e um HD (150 MB/s, 150 operações/s) limitando dois
discos virtuais. Precisa de root e de cgroup blkio (v1). Números de laboratório:
servem para comparar versões, não para prever o seu servidor.

    sudo python3 testes/carga.py ./paiol
"""
import os, random, subprocess, sys, tempfile, threading, time
import boto3
from botocore.config import Config

BIN = os.path.abspath(sys.argv[1]); T = tempfile.mkdtemp(prefix="carga-", dir="/var/tmp"); CG = T + "/cg"
def sh(*a): return subprocess.run(a, check=True, capture_output=True, text=True).stdout.strip()
loops, p = {}, None
def cli(*a, env=None):
    r = subprocess.run([BIN, *a], env=ENV, capture_output=True, text=True); return r.stdout + r.stderr
def cliente(): return boto3.client("s3", endpoint_url="http://127.0.0.1:9860", aws_access_key_id="raiz-teste", aws_secret_access_key="s" * 40, region_name="us-east-1", config=Config(s3={"addressing_style": "path"}, proxies={}, retries={"max_attempts": 1}, max_pool_connections=2))
def limpar_cache(): sh("sync"); open("/proc/sys/vm/drop_caches", "w").write("3")

def usuarios(seg, frios=False, parar=None):
    """8 pessoas usando ao mesmo tempo; devolve as latências em ms."""
    lat = {"baixar": [], "enviar": [], "listar": []}; erros = []; fim = time.time() + seg
    def um(i):
        c, r = cliente(), random.Random(i)
        while time.time() < fim and not (parar and parar.is_set()):
            x = r.random(); t = time.time()
            try:
                if x < .7: op = "baixar"; c.get_object(Bucket="site", Key=f"p{r.randrange(200)}")["Body"].read()
                elif x < .9: op = "enviar"; c.put_object(Bucket="site", Key=f"n{i}-{r.randrange(20)}", Body=CORPO)
                else: op = "listar"; c.list_objects_v2(Bucket="site", MaxKeys=100)
                lat[op].append((time.time() - t) * 1000)
            except Exception as e: erros.append(str(e)[:80])
            time.sleep(.02)
    ts = [threading.Thread(target=um, args=(i,)) for i in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
    return lat, erros
def linha(nome, r):
    lat, erros = r; s = f"{nome:<34}"
    for op, v in lat.items():
        v.sort(); s += f" {op} {v[len(v)//2]:5.0f}/{v[int(len(v)*.95)]:5.0f}/{v[int(len(v)*.99)]:5.0f}" if v else ""
    print(s, f"| {sum(map(len, lat.values()))} pedidos, {len(erros)} erros", erros[:1] or "", flush=True)

CORPO = os.urandom(1 << 20)
try:
    os.mkdir(CG); sh("mount", "-t", "cgroup", "-o", "blkio", "none", CG); G = CG + "/paiol"; os.makedirs(G, exist_ok=True)
    for n, tam, bps, iops in (("ssd", "6G", 500, 20000), ("hd", "6G", 150, 150)):
        sh("truncate", "-s", tam, f"{T}/{n}.img"); sh("mkfs.ext4", "-q", f"{T}/{n}.img"); os.mkdir(f"{T}/{n}")
        l = loops[n] = sh("losetup", "-f", "--show", "--direct-io=on", f"{T}/{n}.img"); sh("mount", l, f"{T}/{n}"); sh("blockdev", "--setra", "2048", l)
        d = os.stat(l).st_rdev; dd = f"{os.major(d)}:{os.minor(d)}"
        for k, v in (("read_bps_device", bps << 20), ("write_bps_device", bps << 20), ("read_iops_device", iops), ("write_iops_device", iops)): open(f"{G}/blkio.throttle.{k}", "w").write(f"{dd} {v}")
    ENV = {"PATH": os.environ["PATH"], "PAIOL_DADOS": T + "/ssd/d", "PAIOL_PORAO": T + "/hd/p", "PAIOL_PORTA": "127.0.0.1:9860", "PAIOL_ACESSO": "raiz-teste", "PAIOL_SEGREDO": "s" * 40, "PAIOL_CHAVE_MESTRA": "ab" * 32, "PAIOL_MIN_LIVRE_MB": "100"}
    p = subprocess.Popen([BIN, "servir"], env=ENV, stdout=open(T + "/log", "w"), stderr=subprocess.STDOUT, preexec_fn=lambda: open(G + "/cgroup.procs", "w").write(str(os.getpid()))); time.sleep(1)
    s = cliente(); s.create_bucket(Bucket="site"); s.create_bucket(Bucket="velho")
    for i in range(200): s.put_object(Bucket="site", Key=f"p{i}", Body=CORPO)
    G300 = os.urandom(150 << 20)
    for i in range(8): s.put_object(Bucket="velho", Key=f"g{i}", Body=G300)
    print("Milissegundos: metade dos pedidos / 95% / 99% ficam abaixo de")
    usuarios(4); limpar_cache(); linha("sem mudança", usuarios(12))
    cli("balde", "porao", "velho", "0.00001"); time.sleep(6); limpar_cache()
    pronto, r = threading.Event(), {}
    def descer(): t = time.time(); r["txt"] = cli("porao", "agora").strip(); r["seg"] = time.time() - t; pronto.set()
    threading.Thread(target=descer).start(); linha("descendo 1,2 GB ao HD", usuarios(600, parar=pronto)); print("   ", r["txt"], f"em {r['seg']:.0f} s")
    cli("balde", "porao", "velho", "desligado"); time.sleep(6); limpar_cache()
    def baixar(k):
        t = time.time(); b = cliente().get_object(Bucket="velho", Key=k)["Body"]; b.read(1); a = time.time() - t; b.read(); return a * 1000, time.time() - t
    a, tot = baixar("g0"); print(f"baixar 150 MB do HD, sozinho:      1º byte {a:.0f} ms, total {tot:.1f} s")
    time.sleep(15); limpar_cache(); a, tot = baixar("g0"); print(f"baixar de novo, já no SSD:          1º byte {a:.0f} ms, total {tot:.1f} s")
    limpar_cache(); ts = [threading.Thread(target=baixar, args=(f"g{i}",)) for i in range(1, 5)]; [t.start() for t in ts]; linha("4 pessoas baixando do HD", usuarios(12)); [t.join() for t in ts]
finally:
    if p: p.kill(); p.wait()
    for n, l in loops.items(): subprocess.run(["umount", "-l", f"{T}/{n}"]); subprocess.run(["losetup", "-d", l])
    subprocess.run(["rmdir", CG + "/paiol"]); subprocess.run(["umount", CG]); subprocess.run(["rm", "-rf", T])
