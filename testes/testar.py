"""Testes de ponta a ponta com boto3 (o cliente oficial da AWS).

    pip install boto3
    go build -o paiol . && python3 testes/testar.py ./paiol
"""
import hashlib, io, json, os, re, shutil, signal, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from boto3.s3.transfer import TransferConfig

BIN = os.path.abspath(sys.argv[1])
RAIZ, SEG, MESTRA = "raiz-teste", "s" * 40, "ab" * 32
TMP = tempfile.mkdtemp(prefix="paiol-")
procs = {}
ok = 0


def certo(cond, nome):
    global ok
    if not cond:
        raise SystemExit(f"FALHOU: {nome}")
    ok += 1
    print("ok  ", nome, flush=True)


def ambiente(i, n):
    e = {"PATH": os.environ["PATH"], "PAIOL_DADOS": f"{TMP}/c{n}/{i}", "PAIOL_PORTA": f"127.0.0.1:{9100+n*100+i}", "PAIOL_ACESSO": RAIZ,
         "PAIOL_SEGREDO": SEG, "PAIOL_CHAVE_MESTRA": MESTRA, "PAIOL_MIN_LIVRE_MB": "10", "PAIOL_REPARO_SEGUNDOS": "2"}
    if n > 1:
        e["PAIOL_SERVIDORES"] = ",".join(f"http://127.0.0.1:{9600+n*100+j}" for j in range(n))
        e["PAIOL_ESTE_SERVIDOR"] = f"http://127.0.0.1:{9600+n*100+i}"
        e["PAIOL_PORTA_INTERNA"] = f"127.0.0.1:{9600+n*100+i}"
    return e


def ligar(i, n, **extra):
    log = open(f"{TMP}/log-{n}-{i}", "a")
    procs[(n, i)] = subprocess.Popen([BIN, "servir"], env={**ambiente(i, n), **extra}, stdout=log, stderr=log)
    for _ in range(100):
        try:
            import socket
            socket.create_connection(("127.0.0.1", 9100 + n * 100 + i), 1).close()
            return
        except OSError:
            time.sleep(0.05)
    raise SystemExit("não subiu: " + open(log.name).read())


def matar(i, n, s=signal.SIGKILL):
    p = procs.pop((n, i)); p.send_signal(s); p.wait()


def cliente(i=0, n=1, ak=RAIZ, sk=SEG, **kw):
    return boto3.client("s3", endpoint_url=f"http://127.0.0.1:{9100+n*100+i}", aws_access_key_id=ak, aws_secret_access_key=sk, region_name="us-east-1",
                        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1}, signature_version="s3v4", proxies={}, **kw))


def erro(f, *cods):
    try:
        f()
    except ClientError as e:
        c = e.response["Error"]["Code"]
        return c in cods or str(e.response["ResponseMetadata"]["HTTPStatusCode"]) in cods or print("   veio", e)
    return False


def http(url, metodo="GET", dados=None, **h):
    try:
        r = urllib.request.build_opener(urllib.request.ProxyHandler({})).open(urllib.request.Request(url, dados, h, method=metodo), timeout=20)
        return r.status, r.read(), r.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read(), e.headers


def cli(*a, i=0, n=1):
    r = subprocess.run([BIN, *a], env=ambiente(i, n), capture_output=True, text=True)
    return r.stdout + r.stderr


def blobs(i, n):
    return [os.path.join(d, f) for d, _, fs in os.walk(f"{TMP}/c{n}/{i}/blobs") for f in fs]


def basico(s, base):
    s.create_bucket(Bucket="fotos")
    certo(erro(lambda: s.create_bucket(Bucket="fotos"), "BucketAlreadyOwnedByYou"), "balde repetido é recusado")
    certo([b["Name"] for b in s.list_buckets()["Buckets"]] == ["fotos"], "listar baldes")
    for nome, d in {"a.txt": b"oi", "vazio": b"", "pasta/ação & espaço+%?#.txt": b"x" * 100, "64k": os.urandom(65536), "64k+1": os.urandom(65537), "../../etc/passwd": b"nao escapa", "barras//duplas/": b"z"}.items():
        r = s.put_object(Bucket="fotos", Key=nome, Body=d, ContentType="text/plain", Metadata={"autor": "ana"})
        g = s.get_object(Bucket="fotos", Key=nome)
        certo(g["Body"].read() == d and g["ETag"] == r["ETag"] == f'"{hashlib.md5(d).hexdigest()}"' and g["Metadata"] == {"autor": "ana"} and g["ContentType"] == "text/plain", f"enviar e baixar {nome!r}")
    for alg in ("CRC32", "SHA1", "SHA256"):
        r = s.put_object(Bucket="fotos", Key="soma", Body=b"abc" * 9999, ChecksumAlgorithm=alg)
        certo(r[f"Checksum{alg}"] and s.head_object(Bucket="fotos", Key="soma", ChecksumMode="ENABLED")[f"Checksum{alg}"] == r[f"Checksum{alg}"], f"checksum {alg}")
    certo(erro(lambda: s.put_object(Bucket="fotos", Key="ruim", Body=b"abc", ContentMD5="AAAAAAAAAAAAAAAAAAAAAA=="), "BadDigest"), "MD5 errado é recusado")
    certo(erro(lambda: s.head_object(Bucket="fotos", Key="ruim"), "404"), "envio recusado não aparece")
    d = os.urandom(200_000)
    s.put_object(Bucket="fotos", Key="faixa", Body=d)
    for f, a, b in [("0-0", 0, 1), ("65535-65536", 65535, 65537), ("131072-", 131072, None), ("-5", -5, None), ("100-999999", 100, None)]:
        g = s.get_object(Bucket="fotos", Key="faixa", Range="bytes=" + f)
        certo(g["Body"].read() == d[a:b] and g["ResponseMetadata"]["HTTPStatusCode"] == 206, f"faixa {f}")
    certo(erro(lambda: s.get_object(Bucket="fotos", Key="faixa", Range="bytes=200000-"), "InvalidRange"), "faixa fora do tamanho")
    et = s.head_object(Bucket="fotos", Key="faixa")["ETag"]
    certo(erro(lambda: s.get_object(Bucket="fotos", Key="faixa", IfNoneMatch=et), "304"), "If-None-Match dá 304")
    certo(erro(lambda: s.get_object(Bucket="fotos", Key="faixa", IfMatch='"x"'), "PreconditionFailed", "412"), "If-Match dá 412")
    s.copy_object(Bucket="fotos", Key="cópia", CopySource={"Bucket": "fotos", "Key": "pasta/ação & espaço+%?#.txt"})
    certo(s.get_object(Bucket="fotos", Key="cópia")["Body"].read() == b"x" * 100, "copiar")

    # envio em partes
    g = os.urandom(23 << 20)
    cfg = TransferConfig(multipart_threshold=5 << 20, multipart_chunksize=8 << 20)
    s.upload_fileobj(io.BytesIO(g), "fotos", "grande", Config=cfg)
    o = io.BytesIO(); s.download_fileobj("fotos", "grande", o, Config=cfg)
    certo(o.getvalue() == g and s.head_object(Bucket="fotos", Key="grande")["ETag"].endswith('-3"'), "arquivo grande em partes")
    s.copy({"Bucket": "fotos", "Key": "grande"}, "fotos", "grande2", Config=cfg)
    certo(s.get_object(Bucket="fotos", Key="grande2")["Body"].read() == g, "cópia em partes")
    u = s.create_multipart_upload(Bucket="fotos", Key="p/q")["UploadId"]
    e1 = s.upload_part(Bucket="fotos", Key="p/q", UploadId=u, PartNumber=1, Body=b"1")["ETag"]
    e2 = s.upload_part(Bucket="fotos", Key="p/q", UploadId=u, PartNumber=2, Body=b"2")["ETag"]
    certo([p["PartNumber"] for p in s.list_parts(Bucket="fotos", Key="p/q", UploadId=u)["Parts"]] == [1, 2], "listar partes")
    certo([x["Key"] for x in s.list_multipart_uploads(Bucket="fotos")["Uploads"]] == ["p/q"], "listar envios")
    fim = lambda ps: s.complete_multipart_upload(Bucket="fotos", Key="p/q", UploadId=u, MultipartUpload={"Parts": ps})
    certo(erro(lambda: fim([{"PartNumber": 1, "ETag": e1}, {"PartNumber": 2, "ETag": e2}]), "EntityTooSmall"), "parte pequena demais")
    certo(erro(lambda: fim([{"PartNumber": 1, "ETag": e2}]), "InvalidPart"), "ETag de parte errado")
    a = fim([{"PartNumber": 1, "ETag": e1}])["ETag"]
    certo(fim([{"PartNumber": 1, "ETag": e1}])["ETag"] == a, "concluir de novo não dá erro")
    u = s.create_multipart_upload(Bucket="fotos", Key="z")["UploadId"]
    s.upload_part(Bucket="fotos", Key="z", UploadId=u, PartNumber=1, Body=b"1")
    s.abort_multipart_upload(Bucket="fotos", Key="z", UploadId=u)
    certo(erro(lambda: s.list_parts(Bucket="fotos", Key="z", UploadId=u), "NoSuchUpload"), "cancelar envio")

    # listagem
    s.create_bucket(Bucket="lista")
    ks = sorted([f"d{i//10}/s/{i:03}" for i in range(60)] + ["raiz1", "raiz2", "d0", "d0x"])
    for k in ks:
        s.put_object(Bucket="lista", Key=k, Body=b"")
    for op in ("list_objects", "list_objects_v2"):
        for tam in (1, 7, 1000):
            pg = list(s.get_paginator(op).paginate(Bucket="lista", PaginationConfig={"PageSize": tam}))
            certo([c["Key"] for p in pg for c in p.get("Contents", [])] == ks, f"{op} em páginas de {tam}")
            pg = list(s.get_paginator(op).paginate(Bucket="lista", Delimiter="/", PaginationConfig={"PageSize": tam}))
            certo([c["Key"] for p in pg for c in p.get("Contents", [])] == ["d0", "d0x", "raiz1", "raiz2"] and [c["Prefix"] for p in pg for c in p.get("CommonPrefixes", [])] == [f"d{i}/" for i in range(6)], f"{op} por pasta, páginas de {tam}")
    certo([c["Prefix"] for c in s.list_objects_v2(Bucket="lista", Prefix="d3/", Delimiter="/")["CommonPrefixes"]] == ["d3/s/"], "prefixo com pasta")
    certo(erro(lambda: s.delete_bucket(Bucket="lista"), "BucketNotEmpty"), "balde cheio não é apagado")
    r = s.delete_objects(Bucket="lista", Delete={"Objects": [{"Key": k} for k in ks]})
    certo(len(r["Deleted"]) == len(ks) and s.list_objects_v2(Bucket="lista")["KeyCount"] == 0, "apagar vários")
    s.delete_bucket(Bucket="lista")
    certo(erro(lambda: s.list_objects_v2(Bucket="lista"), "NoSuchBucket"), "balde vazio é apagado")

    # links assinados
    url = s.generate_presigned_url("put_object", Params={"Bucket": "fotos", "Key": "link.txt"}, ExpiresIn=60)
    certo(http(url, "PUT", b"via link")[0] == 200, "enviar por link assinado")
    url = s.generate_presigned_url("get_object", Params={"Bucket": "fotos", "Key": "link.txt", "ResponseContentDisposition": "attachment"}, ExpiresIn=2)
    st, c, h = http(url)
    certo(c == b"via link" and h["Content-Disposition"] == "attachment", "baixar por link assinado")
    certo(http(url.replace("link.txt", "a.txt"))[0] == 403, "link não vale para outro arquivo")
    certo(http(url, "DELETE")[0] == 403, "link não vale para apagar")
    time.sleep(3)
    certo(http(url)[0] == 403, "link vence")


def seguranca(s, base):
    certo(erro(lambda: cliente(sk="errado" * 8).list_buckets(), "SignatureDoesNotMatch"), "segredo errado")
    certo(erro(lambda: cliente(ak="PAIOLAAAAAAAAAAAAAAA").list_buckets(), "InvalidAccessKeyId"), "chave inexistente")
    certo(http(base + "/")[0] == 403 and http(base + "/fotos/a.txt")[0] == 403 and http(base + "/naoexiste/a")[0] == 403, "anônimo não entra nem descobre baldes")
    for b in ("_chaves", "_baldes", "_partes", "_envios"):
        st = http(f"{base}/{b}/x")[0]
        certo(st in (400, 403), f"balde interno {b} é inacessível")
    s.create_bucket(Bucket="docs"); s.put_object(Bucket="docs", Key="segredo", Body=b"s")
    r = cli("chave", "criar", "--nome", "app", "--baldes", "fotos,site-*", "--nivel", "leitura")
    ak, sk = re.search(r"Acesso:\s+(\S+)", r)[1], re.search(r"Segredo:\s+(\S+)", r)[1]
    l = cliente(ak=ak, sk=sk)
    certo(l.get_object(Bucket="fotos", Key="a.txt")["Body"].read() == b"oi", "chave de leitura lê")
    certo([b["Name"] for b in l.list_buckets()["Buckets"]] == ["fotos"], "chave só vê seus baldes")
    N = "AccessDenied"
    certo(erro(lambda: l.put_object(Bucket="fotos", Key="a.txt", Body=b"x"), N) and erro(lambda: l.delete_object(Bucket="fotos", Key="a.txt"), N) and erro(lambda: l.delete_objects(Bucket="fotos", Delete={"Objects": [{"Key": "a.txt"}]}), N), "chave de leitura não grava nem apaga")
    certo(erro(lambda: l.get_object(Bucket="docs", Key="segredo"), N) and erro(lambda: l.get_object(Bucket="nao-existe", Key="x"), N), "chave não alcança outro balde")
    r = cli("chave", "criar", "--nome", "app2", "--baldes", "fotos", "--nivel", "escrita")
    ak2, sk2 = re.search(r"Acesso:\s+(\S+)", r)[1], re.search(r"Segredo:\s+(\S+)", r)[1]
    e = cliente(ak=ak2, sk=sk2)
    e.put_object(Bucket="fotos", Key="app2", Body=b"1")
    certo(erro(lambda: e.copy_object(Bucket="fotos", Key="roubo", CopySource="docs/segredo"), N), "não copia de balde alheio")
    u = e.create_multipart_upload(Bucket="fotos", Key="r")["UploadId"]
    certo(erro(lambda: e.upload_part_copy(Bucket="fotos", Key="r", UploadId=u, PartNumber=1, CopySource="docs/segredo"), N), "não copia parte de balde alheio")
    certo(erro(lambda: e.create_bucket(Bucket="novo"), N) and erro(lambda: e.delete_bucket(Bucket="fotos"), N), "só o administrador cria e apaga baldes")
    r = subprocess.run([BIN, "chave", "listar"], env={**ambiente(0, 1), "PAIOL_ACESSO": ak2, "PAIOL_SEGREDO": sk2}, capture_output=True, text=True)
    certo(r.returncode != 0 and "negado" in r.stderr, "chave comum não administra")
    cli("chave", "remover", ak); time.sleep(5.2)
    certo(erro(lambda: l.list_buckets(), "InvalidAccessKeyId"), "chave removida para de funcionar")
    cli("balde", "publico", "fotos")
    st, c, h = http(base + "/fotos/a.txt")
    certo(st == 200 and c == b"oi" and h["X-Content-Type-Options"] == "nosniff", "balde público: leitura liberada")
    certo(http(base + "/fotos")[0] == 403 and http(base + "/fotos/a.txt", "PUT", b"x")[0] == 403 and http(base + "/fotos/a.txt", "DELETE")[0] == 403, "balde público: sem listar, gravar ou apagar")
    cli("balde", "privado", "fotos")
    certo(http(base + "/fotos/a.txt")[0] == 403, "voltar a privado")
    certo(erro(lambda: s.put_object_tagging(Bucket="fotos", Key="a.txt", Tagging={"TagSet": [{"Key": "a", "Value": "b"}]}), "NotImplemented") and s.get_object(Bucket="fotos", Key="a.txt")["Body"].read() == b"oi", "recurso não suportado não estraga o arquivo")
    certo(erro(lambda: s.put_object(Bucket="fotos", Key="pub", Body=b"", ACL="public-read"), "NotImplemented"), "ACL pública é recusada às claras")
    s.put_bucket_cors(Bucket="fotos", CORSConfiguration={"CORSRules": [{"AllowedOrigins": ["https://*.site.br"], "AllowedMethods": ["PUT"], "AllowedHeaders": ["*"]}]})
    p = lambda o: http(base + "/fotos/x", "OPTIONS", None, **{"Origin": o, "Access-Control-Request-Method": "PUT", "Access-Control-Request-Headers": "content-type"})[0]
    certo(p("https://app.site.br") == 200 and p("https://mau.com") == 403, "CORS só para origens permitidas")
    s.put_object(Bucket="fotos", Key="uma-vez", Body=b"1", IfNoneMatch="*")
    certo(erro(lambda: s.put_object(Bucket="fotos", Key="uma-vez", Body=b"2", IfNoneMatch="*"), "PreconditionFailed"), "gravar só se não existir")
    ganhou = []
    def corrida(i):
        try: s.put_object(Bucket="fotos", Key="corrida", Body=str(i).encode(), IfNoneMatch="*"); ganhou.append(i)
        except ClientError: pass
    ts = [threading.Thread(target=corrida, args=(i,)) for i in range(20)]; [t.start() for t in ts]; [t.join() for t in ts]
    certo(len(ganhou) == 1 and s.get_object(Bucket="fotos", Key="corrida")["Body"].read() == str(ganhou[0]).encode(), "20 gravações ao mesmo tempo: só uma vence")

    marca = b"TEXTO-SECRETO-123" * 50
    s.put_object(Bucket="docs", Key="cif", Body=marca)
    disco = b"".join(open(f, "rb").read() for f in blobs(0, 1)) + open(f"{TMP}/c1/0/indice.db", "rb").read()
    certo(b"TEXTO-SECRETO" not in disco and sk2.encode() not in disco, "disco não tem conteúdo nem segredos às claras")
    antes = set(blobs(0, 1))
    s.put_object(Bucket="docs", Key="dano", Body=b"q" * 300_000)
    f, = set(blobs(0, 1)) - antes
    with open(f, "r+b") as a:
        a.seek(10); a.write(b"\0\0\0\0")
    certo(erro(lambda: s.get_object(Bucket="docs", Key="dano"), "InternalError", "500"), "arquivo adulterado no disco não é entregue")
    antes = set(blobs(0, 1)); s.put_object(Bucket="docs", Key="dano", Body=b"novo")
    certo(f not in blobs(0, 1), "sobrescrever libera o espaço antigo")

    s.put_object(Bucket="docs", Key="duravel", Body=b"d" * 100_000)
    matar(0, 1); ligar(0, 1)
    certo(s.get_object(Bucket="docs", Key="duravel")["Body"].read() == b"d" * 100_000, "sobrevive a queda brusca")
    matar(0, 1, signal.SIGTERM)
    r = subprocess.run([BIN, "servir"], env={**ambiente(0, 1), "PAIOL_CHAVE_MESTRA": "cd" * 32}, capture_output=True, text=True, timeout=10)
    certo(r.returncode == 1 and "CHAVE_MESTRA" in r.stderr, "recusa chave mestra trocada")
    r = subprocess.run([BIN, "servir"], env={**ambiente(0, 1), "PAIOL_SEGREDO": "curto"}, capture_output=True, text=True, timeout=10)
    certo(r.returncode == 1, "recusa segredo fraco")


def cluster():
    n = 4
    for i in range(n): ligar(i, n)
    cs = [cliente(i, n) for i in range(n)]
    cs[0].create_bucket(Bucket="nuvem")
    dados = {f"o{i}": os.urandom(150_000 + i) for i in range(40)}
    for i, (k, d) in enumerate(dados.items()): cs[i % n].put_object(Bucket="nuvem", Key=k, Body=d)
    qtd = [len(blobs(i, n)) for i in range(n)]
    certo(sum(qtd) == 120 and all(qtd), f"3 cópias espalhadas por 4 servidores {qtd}")
    todos = lambda c: all(c.get_object(Bucket="nuvem", Key=k)["Body"].read() == d for k, d in dados.items())
    certo(all(todos(c) for c in cs), "todos os servidores entregam tudo")
    certo(http(f"http://127.0.0.1:{9600+n*100}/i/listar?b=_chaves")[0] == 403, "porta interna exige assinatura")

    matar(1, n)
    certo(todos(cs[0]) and [c["Key"] for c in cs[0].list_objects_v2(Bucket="nuvem")["Contents"]] == sorted(dados), "um servidor fora: lê e lista tudo")
    for i in range(40, 60):
        dados[f"o{i}"] = os.urandom(90_000); cs[2].put_object(Bucket="nuvem", Key=f"o{i}", Body=dados[f"o{i}"])
    for i in range(10): cs[3].delete_object(Bucket="nuvem", Key=f"o{i}"); del dados[f"o{i}"]
    dados["o20"] = b"versao nova"; cs[0].put_object(Bucket="nuvem", Key="o20", Body=b"versao nova")
    certo(todos(cs[3]), "um servidor fora: grava e apaga normalmente")
    matar(2, n)
    certo(erro(lambda: cs[0].list_objects_v2(Bucket="nuvem"), "ServiceUnavailable"), "dois fora: avisa em vez de dar lista incompleta")
    certo(http(f"http://127.0.0.1:{9100+n*100}/_paiol/saude")[0] == 503, "dois fora: saúde indica problema")
    ligar(2, n); ligar(1, n)
    for _ in range(60):
        if sum(len(blobs(i, n)) for i in range(n)) == 3 * len(dados): break
        time.sleep(1)
    certo(sum(len(blobs(i, n)) for i in range(n)) == 3 * len(dados), "servidor voltou: cópias que faltavam foram refeitas")
    certo(todos(cs[1]) and [c["Key"] for c in cs[1].list_objects_v2(Bucket="nuvem")["Contents"]] == sorted(dados), "apagados não ressuscitam")

    for f in blobs(0, n):
        with open(f, "r+b") as a: a.seek(os.path.getsize(f) // 2); a.write(b"\xde\xad\xbe\xef")
    certo(todos(cs[0]), "disco inteiro corrompido em um servidor: outro assume no meio da leitura")

    time.sleep(2)
    ruins = 0
    for f in blobs(0, n):
        with open(f, "rb") as a: a.seek(os.path.getsize(f) // 2); ruins += a.read(4) == b"\xde\xad\xbe\xef"
    certo(ruins == 0, "cópias estragadas foram refeitas sozinhas")

    # derruba um servidor durante um envio grande
    g = os.urandom(60 << 20); res = []
    class Lento(io.BytesIO):
        def read(self, *a): time.sleep(0.002); return super().read(*a)
    t = threading.Thread(target=lambda: res.append(cs[0].put_object(Bucket="nuvem", Key="meio", Body=Lento(g), ContentLength=len(g))))
    t.start(); time.sleep(0.4); matar(3, n); t.join()
    certo(res and cs[1].get_object(Bucket="nuvem", Key="meio")["Body"].read() == g, "servidor cai durante o envio: arquivo sai inteiro")
    u = cs[0].create_multipart_upload(Bucket="nuvem", Key="mp")["UploadId"]
    ps = [{"PartNumber": j + 1, "ETag": cs[j].upload_part(Bucket="nuvem", Key="mp", UploadId=u, PartNumber=j + 1, Body=g[j * (20 << 20):(j + 1) * (20 << 20)])["ETag"]} for j in range(3)]
    cs[2].complete_multipart_upload(Bucket="nuvem", Key="mp", UploadId=u, MultipartUpload={"Parts": ps})
    certo(cs[0].get_object(Bucket="nuvem", Key="mp")["Body"].read() == g, "partes enviadas a servidores diferentes")
    print(cli("estado", i=0, n=n))


def expansao():
    """Um servidor vira três, sem perder nada."""
    d = f"{TMP}/c1/0"
    ligar(0, 1); s = cliente()
    antes = {c["Key"]: s.get_object(Bucket="fotos", Key=c["Key"])["Body"].read() for c in s.list_objects_v2(Bucket="fotos")["Contents"]}
    matar(0, 1, signal.SIGTERM)
    os.makedirs(f"{TMP}/c3"); shutil.copytree(d, f"{TMP}/c3/0")
    for i in range(3): ligar(i, 3)
    c = cliente(1, 3)
    for _ in range(60):
        time.sleep(1)
        try:
            if len({len(blobs(i, 3)) for i in range(3)}) == 1: break
        except OSError: pass
    time.sleep(3)
    matar(0, 3)  # o servidor original some
    certo({x["Key"]: c.get_object(Bucket="fotos", Key=x["Key"])["Body"].read() for x in c.list_objects_v2(Bucket="fotos")["Contents"]} == antes, "de 1 para 3 servidores: dados migrados, original pode cair")


try:
    ligar(0, 1)
    s = cliente(); base = "http://127.0.0.1:9200"
    basico(s, base); seguranca(s, base); cluster(); expansao()
    logs = "".join(open(f"{TMP}/{f}").read() for f in os.listdir(TMP) if f.startswith("log"))
    certo("falha inesperada" not in logs and "DATA RACE" not in logs, "nenhuma falha inesperada nos registros")
    certo(SEG not in logs and "X-Amz-Signature" not in logs, "registros não vazam segredos")
    print(f"\n{ok} verificações passaram")
finally:
    for p in procs.values(): p.kill()
    if "--manter" in sys.argv: print(TMP)
    else: shutil.rmtree(TMP, ignore_errors=True)
