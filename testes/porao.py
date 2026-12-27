"""Testes do Porão. Precisa de root, porque monta dois discos pequenos na memória.

    pip install boto3
    go build -o paiol . && sudo python3 testes/porao.py ./paiol
"""
import os, re, signal, subprocess, sys, tempfile, threading, time
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

BIN = os.path.abspath(sys.argv[1]); T = tempfile.mkdtemp(prefix="porao-"); SSD, HD = T + "/ssd", T + "/hd"
DIA = 3 / 86400  # 3 segundos
for d, t in ((SSD, 120), (HD, 400)):
    os.mkdir(d); subprocess.run(["mount", "-t", "tmpfs", "-o", f"size={t}m", "tmpfs", d], check=True)
BASE = {"PATH": os.environ["PATH"], "PAIOL_DADOS": SSD + "/d", "PAIOL_PORTA": "127.0.0.1:9850", "PAIOL_ACESSO": "raiz-teste", "PAIOL_SEGREDO": "s" * 40, "PAIOL_CHAVE_MESTRA": "ab" * 32, "PAIOL_MIN_LIVRE_MB": "10"}
COM = {**BASE, "PAIOL_PORAO": HD + "/p"}
p = None; n = 0

def certo(c, nome):
    global n
    if not c: raise SystemExit("FALHOU: " + nome)
    n += 1; print("ok  ", nome, flush=True)
def ligar(env):
    global p
    p = subprocess.Popen([BIN, "servir"], env=env, stdout=open(T + "/log", "a"), stderr=subprocess.STDOUT); time.sleep(1)
def parar(s=signal.SIGTERM): p.send_signal(s); p.wait()
def recusa(env):
    r = subprocess.run([BIN, "servir"], env=env, capture_output=True, text=True, timeout=10); return r.returncode == 1 and r.stderr
def cli(*a):
    r = subprocess.run([BIN, *a], env=BASE, capture_output=True, text=True); return r.stdout + r.stderr
def arqs(d): return {f for _, _, fs in os.walk(d + "/blobs") for f in fs}
def quente(): return arqs(SSD + "/d")
def frio(): return arqs(HD + "/p")
def ler(k, b="fotos", **a): return s.get_object(Bucket=b, Key=k, **a)["Body"].read()
def espera(f, t=8):
    fim = time.time() + t
    while time.time() < fim:
        if f(): return True
        time.sleep(.1)
    return False

s = boto3.client("s3", endpoint_url="http://127.0.0.1:9850", aws_access_key_id="raiz-teste", aws_secret_access_key="s" * 40, region_name="us-east-1", config=Config(s3={"addressing_style": "path"}, proxies={}, retries={"max_attempts": 1}))
try:
    ligar(BASE)
    s.create_bucket(Bucket="fotos"); s.create_bucket(Bucket="outro")
    d = {f"f{i}": os.urandom(1_000_000 + i) for i in range(10)}
    for k, v in d.items(): s.put_object(Bucket="fotos", Key=k, Body=v)
    s.put_object(Bucket="fotos", Key="miudo", Body=b"x" * 1000); s.put_object(Bucket="outro", Key="o", Body=b"o" * 500_000)
    certo("segundo disco" in cli("porao") and "segundo disco" in cli("balde", "porao", "fotos", "90"), "sem segundo disco: avisa e não liga")
    parar(); ligar(COM); time.sleep(4)
    certo("0 arquivos" in cli("porao", "agora") and not frio(), "disco configurado, mas opção desligada: nada desce")
    certo("Pronto" in cli("balde", "porao", "fotos", "90") and "após 90 dias" in cli("porao"), "ligar por balde")
    certo("0 arquivos" in cli("porao", "agora"), "arquivo recente não desce")
    cli("balde", "porao", "fotos", str(DIA)); ler("f0")
    certo("9 arquivos" in cli("porao", "agora") and len(frio()) == 9 and len(quente()) == 3, "só os parados descem; o usado, o miúdo e o outro balde ficam")
    certo([o["Size"] for o in s.list_objects_v2(Bucket="fotos")["Contents"]][:10] == [len(v) for v in d.values()] and s.head_object(Bucket="fotos", Key="f1")["ContentLength"] == len(d["f1"]) and len(frio()) == 9, "listar e consultar não mudam nem contam como uso")
    certo(ler("f1") == d["f1"] and ler("f2", Range="bytes=70000-90000") == d["f2"][70000:90001], "baixar direto do porão, inteiro e em parte")
    certo(espera(lambda: len(frio()) == 7 and len(quente()) == 5), "baixados voltam sozinhos ao SSD")
    cli("balde", "porao", "fotos", str(8 / 86400)); time.sleep(9); ler("f3"); time.sleep(1); parar(); ligar(COM)
    cli("porao", "agora"); certo(len(frio()) == 9 and len(quente()) == 3, "uso é lembrado depois de reiniciar")
    cli("balde", "porao", "fotos", str(DIA)); time.sleep(4); cli("porao", "agora"); certo(len(frio()) == 10, "parados de novo, descem de novo")
    parar(signal.SIGKILL); ligar(COM); certo(all(ler(k) == v for k, v in d.items()), "queda brusca: tudo íntegro")
    espera(lambda: not frio()); time.sleep(4); cli("porao", "agora")
    s.delete_object(Bucket="fotos", Key="f9"); s.put_object(Bucket="fotos", Key="f8", Body=b"novo" * 100_000)
    certo(len(frio()) == 8 and ler("f8") == b"novo" * 100_000, "apagar e sobrescrever liberam o porão"); del d["f9"]; d["f8"] = b"novo" * 100_000

    erros, fim = [], time.time() + 12
    def leitor():
        while time.time() < fim:
            for k, v in d.items():
                try:
                    if ler(k) != v: erros.append("conteúdo")
                except Exception as e: erros.append(str(e))
                time.sleep(.05)
    cli("balde", "porao", "fotos", "0.000001")
    ts = [threading.Thread(target=leitor) for _ in range(4)]; [t.start() for t in ts]; mov = 0
    while time.time() < fim: mov += int(re.match(r"(\d+)", cli("porao", "agora"))[1])
    [t.join() for t in ts]
    certo(not erros and mov > 10, f"ler enquanto {mov} arquivos mudam de disco: nenhum erro {erros[:1]}")

    time.sleep(3); cli("porao", "agora"); parar(); certo(len(frio()) == 9, "todos parados descem")
    r = recusa(BASE); certo(r and "porao esvaziar" in r, "não deixa tirar o disco com arquivos dentro")
    subprocess.run(["mount", "--bind", SSD + "/d/tmp", HD], check=True)
    r = recusa(COM); subprocess.run(["umount", HD], check=True)
    certo(r and "montado" in r, "HD desmontado: recusa iniciar em vez de mostrar arquivos sumidos")

    ligar(COM); cli("balde", "porao", "fotos", "desligado"); time.sleep(5.2)
    certo("0 arquivos" in cli("porao", "agora"), "desligar no balde para a descida")
    for i in range(20): s.put_object(Bucket="outro", Key=f"g{i}", Body=os.urandom(9_000_000))
    certo(all(len(ler(f"g{i}", "outro")) == 9_000_000 for i in range(20)), "SSD cheio: novos arquivos vão para o HD em vez de falhar")
    certo("não tem espaço" in cli("porao", "esvaziar"), "esvaziar sem espaço no SSD avisa")
    for i in range(20): s.delete_object(Bucket="outro", Key=f"g{i}")
    parar(); ligar(COM)
    cli("balde", "porao", "outro", "sempre"); s.put_object(Bucket="outro", Key="novo", Body=b"n" * 300_000); time.sleep(5.2)
    certo("2 arquivos" in cli("porao", "agora") and "sempre no porão" in cli("porao") and ler("novo", "outro") == b"n" * 300_000 and ler("o", "outro"), "balde sempre no HD: tudo desce sem esperar")
    antes = frio(); time.sleep(3); certo(frio() == antes, "balde sempre no HD: baixar não faz voltar")
    s.delete_object(Bucket="outro", Key="novo"); cli("balde", "porao", "outro", "padrao")
    certo("Pronto" in cli("porao", "esvaziar") and not frio(), "esvaziar traz tudo de volta")
    s.create_bucket(Bucket="cofre"); s.put_object(Bucket="cofre", Key="c", Body=b"0" * 300_000)
    s.put_bucket_versioning(Bucket="cofre", VersioningConfiguration={"Status": "Enabled"})
    parar(); ligar(COM); vs = ["null"] + [s.put_object(Bucket="cofre", Key="c", Body=b"%d" % i * 300_000)["VersionId"] for i in (1, 2, 3)]
    cli("balde", "porao", "cofre", "sempre"); time.sleep(5.2)
    certo("4 arquivos" in cli("porao", "agora") and len(frio()) == 4, "versões antigas também descem, sem contar em dobro")
    s.delete_object(Bucket="cofre", Key="c", VersionId=vs.pop())
    certo(len(frio()) == 3 and ler("c", "cofre") == b"2" * 300_000 and all(ler("c", "cofre", VersionId=v) == b"%d" % i * 300_000 for i, v in enumerate(vs)), "apagar a vigente libera o porão, e as outras versões são lidas dele")
    certo("Pronto" in cli("porao", "esvaziar") and not frio(), "esvaziar traz as versões também")
    parar(); ligar(BASE); certo(all(ler(k) == v for k, v in d.items()) and all(ler("c", "cofre", VersionId=v) == b"%d" % i * 300_000 for i, v in enumerate(vs)), "disco retirado: tudo íntegro no SSD")
    for v in vs: s.delete_object(Bucket="cofre", Key="c", VersionId=v)
    parar(); ligar({**COM, "PAIOL_PORAO_DIAS": str(DIA)}); time.sleep(4); cli("porao", "agora")
    certo(len(frio()) == 1, "padrão da instalação vale só onde o balde não diz o contrário")
    f, = frio(); q = HD + f"/p/blobs/{f[:2]}/{f[2:4]}/{f}"
    with open(q, "r+b") as a: a.seek(99); a.write(b"\0\0\0\0")
    try: ler("o", "outro"); ok = False
    except ClientError: ok = True
    time.sleep(1); certo(ok and frio() == {f}, "arquivo danificado no HD não é entregue nem copiado ao SSD")
    log = open(T + "/log").read(); certo("DATA RACE" not in log and "falha inesperada" not in log, "nenhuma falha inesperada")
    print(f"\n{n} verificações do Porão passaram")
finally:
    if p: p.kill(); p.wait()
    for d_ in (SSD, HD): subprocess.run(["umount", "-l", d_])
    subprocess.run(["rm", "-rf", T])
