"""Testes de ponta a ponta com boto3 (o cliente oficial da AWS).

    pip install boto3
    go build -o paiol . && python3 testes/testar.py ./paiol
"""
import datetime, hashlib, io, json, os, re, shutil, signal, subprocess, sys, tempfile, threading, time, urllib.error, urllib.request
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


def assentar(n):
    """Espera a mudança de servidores terminar: antes disso, listar exige todos no ar."""
    for _ in range(90):
        if "Mudança de servidores: terminada" in cli("estado", n=n): return
        time.sleep(1)
    raise SystemExit("a mudança de servidores não terminou: " + cli("estado", n=n))


def todos_no_ar(n):
    """Espera o servidor 0 falar com todos: quem voltou ainda é dado por fora por alguns segundos."""
    for _ in range(60):
        if cli("estado", n=n).split().count("sim") == n: return
        time.sleep(0.5)
    raise SystemExit("há servidores fora do ar: " + cli("estado", n=n))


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


def conj(d): return {"TagSet": [{"Key": k, "Value": v} for k, v in d.items()]}


def tags(c, k, b="etiq", **a): return {t["Key"]: t["Value"] for t in c.get_object_tagging(Bucket=b, Key=k, **a)["TagSet"]}


def etiquetas(s, base):
    B = "etiq"; s.create_bucket(Bucket=B); D = {"projeto": "Colheita 2026", "ação": "a+b=c/@", "vazia": ""}
    poe = lambda k, d, c=s, **a: c.put_object_tagging(Bucket=B, Key=k, Tagging=conj(d), **a)
    conta = lambda k, **a: [f(Bucket=B, Key=k, **a)["ResponseMetadata"]["HTTPHeaders"].get("x-amz-tagging-count") for f in (s.head_object, s.get_object)]
    s.put_object(Bucket=B, Key="a", Body=b"oi", Metadata={"x": "1"}); antes = s.head_object(Bucket=B, Key="a")
    certo(tags(s, "a") == {} and conta("a") == [None, None], "objeto nasce sem etiquetas")
    time.sleep(1.1); poe("a", D); h = s.head_object(Bucket=B, Key="a")
    certo(tags(s, "a") == D and conta("a") == ["3", "3"], "etiquetar um objeto")
    certo(all(h[x] == antes[x] for x in ("LastModified", "ETag", "Metadata", "ContentLength")) and s.get_object(Bucket=B, Key="a")["Body"].read() == b"oi", "etiquetar não muda o arquivo nem a data")
    poe("a", {"só": "esta"})
    certo(tags(s, "a") == {"só": "esta"}, "etiquetar de novo troca a lista toda")
    s.delete_object_tagging(Bucket=B, Key="a")
    certo(tags(s, "a") == {} and conta("a") == [None, None], "tirar as etiquetas")
    s.put_object(Bucket=B, Key="b", Body=b"b", Tagging="cor=verde&nome=a%20b%2B&s")
    certo(tags(s, "b") == {"cor": "verde", "nome": "a b+", "s": ""}, "enviar já com etiquetas")
    cp = lambda k, **a: s.copy_object(Bucket=B, Key=k, CopySource={"Bucket": B, "Key": "b"}, **a)
    cp("c1"); cp("c2", TaggingDirective="REPLACE", Tagging="cor=azul"); cp("c3", TaggingDirective="REPLACE"); cp("c4", MetadataDirective="REPLACE", Metadata={"y": "2"})
    certo(tags(s, "c1") == tags(s, "c4") == tags(s, "b") and tags(s, "c2") == {"cor": "azul"} and tags(s, "c3") == {}, "copiar mantém ou troca as etiquetas")
    cp("c5", Tagging="cor=azul"); cp("c6", Tagging="cor=azul", TaggingDirective="COPY", MetadataDirective="REPLACE")
    certo(tags(s, "c5") == tags(s, "c6") == tags(s, "b"), "etiqueta em cópia sem REPLACE não vale, como no S3")
    u = s.create_multipart_upload(Bucket=B, Key="mp", Tagging="em=partes")["UploadId"]
    e = s.upload_part(Bucket=B, Key="mp", UploadId=u, PartNumber=1, Body=b"1")["ETag"]
    s.complete_multipart_upload(Bucket=B, Key="mp", UploadId=u, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": e}]})
    certo(tags(s, "mp") == {"em": "partes"}, "envio em partes com etiquetas")
    url = s.generate_presigned_url("put_object", Params={"Bucket": B, "Key": "link", "Tagging": "via=link"}, ExpiresIn=60)
    certo(http(url, "PUT", b"x", **{"x-amz-tagging": "via=link"})[0] == 200 and tags(s, "link") == {"via": "link"} and http(url, "PUT", b"x", **{"x-amz-tagging": "via=outra"})[0] == 403, "link assinado com etiquetas")

    dez = {f"k{i}": "v" for i in range(10)}; poe("a", dez)
    ruins = [({**dez, "k10": "v"}, "BadRequest"), ({"x" * 129: "v"}, "InvalidTag"), ({"x": "v" * 257}, "InvalidTag"), ({"aws:x": "v"}, "InvalidTag"), ({"x": "<b>"}, "InvalidTag")]
    certo(all(erro(lambda: poe("a", d), c) for d, c in ruins) and erro(lambda: s.put_object_tagging(Bucket=B, Key="a", Tagging={"TagSet": [{"Key": "a", "Value": "1"}] * 2}), "InvalidTag") and tags(s, "a") == dez, "limites das etiquetas de objeto")
    certo(erro(lambda: s.put_object(Bucket=B, Key="n", Body=b"", Tagging="&".join(f"k{i}=v" for i in range(11))), "BadRequest") and erro(lambda: s.put_object(Bucket=B, Key="n", Body=b"", Tagging="a=1&a=2"), "InvalidArgument") and erro(lambda: s.head_object(Bucket=B, Key="n"), "404"), "etiqueta inválida no envio: nada é gravado")
    certo(erro(lambda: poe("nao-ha", dez), "NoSuchKey") and erro(lambda: tags(s, "nao-ha"), "NoSuchKey") and erro(lambda: tags(s, "a", VersionId="f" * 32), "NoSuchVersion"), "etiquetar o que não existe")

    certo(erro(lambda: s.get_bucket_tagging(Bucket=B), "NoSuchTagSet"), "balde nasce sem etiquetas")
    cin = {f"k{i}": "v" for i in range(50)}; s.put_bucket_tagging(Bucket=B, Tagging=conj(cin)); le = lambda: {t["Key"]: t["Value"] for t in s.get_bucket_tagging(Bucket=B)["TagSet"]}
    certo(le() == cin and erro(lambda: s.put_bucket_tagging(Bucket=B, Tagging=conj({**cin, "a": "b"})), "BadRequest") and le() == cin, "etiquetas de balde, até 50")
    s.delete_bucket_tagging(Bucket=B)
    certo(erro(le, "NoSuchTagSet"), "tirar as etiquetas do balde"); s.put_bucket_tagging(Bucket=B, Tagging=conj(D))

    s.put_bucket_versioning(Bucket=B, VersioningConfiguration={"Status": "Enabled"})
    certo(le() == D, "ligar o versionamento mantém as etiquetas do balde")
    v1 = s.put_object(Bucket=B, Key="v", Body=b"1", Tagging="n=1")["VersionId"]; v2 = s.put_object(Bucket=B, Key="v", Body=b"2", Tagging="n=2")["VersionId"]
    r = poe("v", {"n": "um"}, VersionId=v1)
    certo(r["VersionId"] == v1 and tags(s, "v") == {"n": "2"} and tags(s, "v", VersionId=v1) == {"n": "um"} and s.get_object_tagging(Bucket=B, Key="v")["VersionId"] == v2 and conta("v", VersionId=v1) == ["1", "1"] and len(ids(s, B, Prefix="v")) == 2, "etiquetas por versão, sem criar versão nova")
    s.delete_object(Bucket=B, Key="v", VersionId=v2)
    certo(tags(s, "v") == {"n": "um"}, "a etiqueta acompanha a versão que volta")
    certo(s.delete_object_tagging(Bucket=B, Key="v", VersionId=v1)["VersionId"] == v1 and tags(s, "v") == {}, "tirar as etiquetas de uma versão"); poe("v", {"n": "fim"})
    mk = s.delete_object(Bucket=B, Key="b")["VersionId"]
    certo(all(erro(f, "MethodNotAllowed") for f in (lambda: tags(s, "b", VersionId=mk), lambda: poe("b", {}, VersionId=mk), lambda: s.delete_object_tagging(Bucket=B, Key="b", VersionId=mk))) and erro(lambda: poe("b", {"a": "b"}), "NoSuchKey") and tags(s, "b", VersionId="null")["cor"] == "verde", "marcador de exclusão não tem etiquetas")

    def ch(nivel):
        r = cli("chave", "criar", "--nome", "e", "--baldes", B, "--nivel", nivel)
        return cliente(ak=re.search(r"Acesso:\s+(\S+)", r)[1], sk=re.search(r"Segredo:\s+(\S+)", r)[1])
    l, g = ch("leitura"), ch("escrita"); N = "AccessDenied"; poe("a", {"g": "1"}, g)
    certo(tags(l, "a") == {"g": "1"} and erro(lambda: poe("a", {}, l), N) and erro(lambda: l.delete_object_tagging(Bucket=B, Key="a"), N), "chave de leitura só lê etiquetas")
    certo(all(erro(lambda: c.put_bucket_tagging(Bucket=B, Tagging=conj(D)), N) and erro(lambda: c.delete_bucket_tagging(Bucket=B), N) for c in (l, g)) and l.get_bucket_tagging(Bucket=B)["TagSet"], "só o administrador muda etiquetas de balde")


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
    certo(erro(lambda: s.put_object_acl(Bucket="fotos", Key="a.txt", ACL="public-read"), "NotImplemented") and s.get_object(Bucket="fotos", Key="a.txt")["Body"].read() == b"oi", "recurso não suportado não estraga o arquivo")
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


def ids(s, b, **a):
    """Versões e marcadores: [(chave, versão, vigente, é marcador)]."""
    r = [(v["Key"], v["VersionId"], v["IsLatest"], m) for p in s.get_paginator("list_object_versions").paginate(Bucket=b, **a) for m, c in ((False, "Versions"), (True, "DeleteMarkers")) for v in p.get(c, [])]
    return sorted(r)


def versoes(s, base):
    ligar(0, 1)
    B = "cofre"; le = lambda k, **a: s.get_object(Bucket=B, Key=k, **a)["Body"].read()
    liga = lambda st, **a: s.put_bucket_versioning(Bucket=B, VersioningConfiguration={"Status": st, **a})
    s.create_bucket(Bucket=B)
    certo("Status" not in s.get_bucket_versioning(Bucket=B), "versionamento nasce desligado")
    s.put_object(Bucket=B, Key="a", Body=b"antigo", Metadata={"x": "1"}); s.put_object(Bucket=B, Key="b", Body=b"b antigo")
    certo("VersionId" not in s.head_object(Bucket=B, Key="a") and ids(s, B) == [("a", "null", True, False), ("b", "null", True, False)], "objeto de antes é a versão null")
    certo(erro(lambda: liga("Enabled", MFADelete="Enabled"), "NotImplemented") and erro(lambda: liga("Ligado"), "MalformedXML") and "Status" not in s.get_bucket_versioning(Bucket=B), "MfaDelete e estado inválido são recusados")
    liga("Enabled")
    certo(s.get_bucket_versioning(Bucket=B)["Status"] == "Enabled", "ligar o versionamento")
    v1 = s.put_object(Bucket=B, Key="a", Body=b"um", ContentType="text/plain")["VersionId"]; v2 = s.put_object(Bucket=B, Key="a", Body=b"dois")["VersionId"]
    g = s.get_object(Bucket=B, Key="a")
    certo(g["VersionId"] == v2 != v1 and g["Body"].read() == b"dois" and le("a", VersionId=v1) == b"um" and le("a", VersionId="null") == b"antigo", "sobrescrever guarda as versões")
    h = s.head_object(Bucket=B, Key="a", VersionId="null")
    certo(h["VersionId"] == "null" and h["Metadata"] == {"x": "1"} and s.head_object(Bucket=B, Key="a", VersionId=v1)["ContentType"] == "text/plain" and le("a", VersionId=v1, Range="bytes=1-") == b"m", "consultar e ler trecho de versão")
    certo(s.head_object(Bucket=B, Key="b")["VersionId"] == "null", "objeto antigo em balde versionado informa null")
    certo(erro(lambda: le("a", VersionId="f" * 32), "NoSuchVersion") and erro(lambda: le("a", VersionId="../x"), "InvalidArgument") and erro(lambda: le("b", VersionId=v1), "NoSuchVersion"), "versão inexistente, inválida ou de outro objeto")
    r = s.delete_object(Bucket=B, Key="a"); mk = r["VersionId"]
    certo(r["DeleteMarker"] is True and erro(lambda: le("a"), "NoSuchKey") and le("a", VersionId=v2) == b"dois" and [c["Key"] for c in s.list_objects_v2(Bucket=B)["Contents"]] == ["b"], "apagar cria marcador e some da lista")
    st, _, hd = http(s.generate_presigned_url("get_object", Params={"Bucket": B, "Key": "a"}))
    certo(st == 404 and hd["x-amz-delete-marker"] == "true" and hd["x-amz-version-id"] == mk, "404 informa o marcador")
    st, _, hd = http(s.generate_presigned_url("get_object", Params={"Bucket": B, "Key": "a", "VersionId": mk}))
    certo(st == 405 and hd["Allow"] == "DELETE" and hd["Last-Modified"] and hd["x-amz-delete-marker"] == "true", "405 do marcador traz Allow e Last-Modified")
    certo(erro(lambda: le("a", VersionId=mk), "MethodNotAllowed") and erro(lambda: s.head_object(Bucket=B, Key="a", VersionId=mk), "405"), "ler um marcador dá 405")
    certo(ids(s, B) == sorted([("a", mk, True, True), ("a", v2, False, False), ("a", v1, False, False), ("a", "null", False, False), ("b", "null", True, False)]), "listar versões")
    for tam in (1, 2, 3): certo(ids(s, B, PaginationConfig={"PageSize": tam}) == ids(s, B), f"listar versões em páginas de {tam}")
    s.put_object(Bucket=B, Key="novo se não existe", Body=b"1", IfNoneMatch="*"); s.put_object(Bucket=B, Key="p/ação+1", Body=b"1")
    r = s.delete_object(Bucket=B, Key="novo se não existe"); s.put_object(Bucket=B, Key="novo se não existe", Body=b"2", IfNoneMatch="*")
    certo(erro(lambda: s.put_object(Bucket=B, Key="novo se não existe", Body=b"3", IfNoneMatch="*"), "PreconditionFailed"), "If-None-Match: marcador conta como inexistente")
    r = s.list_object_versions(Bucket=B, Delimiter="/")
    certo([p["Prefix"] for p in r["CommonPrefixes"]] == ["p/"] and [v["Key"] for v in s.list_object_versions(Bucket=B, Prefix="p/")["Versions"]] == ["p/ação+1"], "listar versões por pasta e prefixo")
    r = s.delete_object(Bucket=B, Key="a", VersionId=mk)
    certo(r["DeleteMarker"] is True and r["VersionId"] == mk and le("a") == b"dois", "apagar o marcador traz o arquivo de volta")
    r = s.delete_object(Bucket=B, Key="a", VersionId=v2)
    certo(r["VersionId"] == v2 and "DeleteMarker" not in r and le("a") == b"um" and erro(lambda: le("a", VersionId=v2), "NoSuchVersion"), "apagar a vigente traz a anterior")
    r = s.copy_object(Bucket=B, Key="a", CopySource={"Bucket": B, "Key": "a", "VersionId": "null"})
    certo(le("a") == b"antigo" and r["CopySourceVersionId"] == "null" and s.head_object(Bucket=B, Key="a")["VersionId"] == r["VersionId"] and s.head_object(Bucket=B, Key="a")["Metadata"] == {"x": "1"}, "copiar uma versão antiga por cima")
    mk = s.delete_object(Bucket=B, Key="b")["VersionId"]
    certo(erro(lambda: s.copy_object(Bucket=B, Key="c", CopySource={"Bucket": B, "Key": "b", "VersionId": mk}), "InvalidRequest") and erro(lambda: s.copy_object(Bucket=B, Key="c", CopySource={"Bucket": B, "Key": "b"}), "NoSuchKey"), "marcador não serve de origem de cópia")
    u = s.create_multipart_upload(Bucket=B, Key="mp")["UploadId"]
    r = s.upload_part_copy(Bucket=B, Key="mp", UploadId=u, PartNumber=1, CopySource={"Bucket": B, "Key": "a", "VersionId": v1})
    fim = lambda: s.complete_multipart_upload(Bucket=B, Key="mp", UploadId=u, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": r["CopyPartResult"]["ETag"]}]})
    c = fim()
    certo(r["CopySourceVersionId"] == v1 and s.head_object(Bucket=B, Key="mp")["VersionId"] == c["VersionId"] == fim()["VersionId"] and le("mp", VersionId=c["VersionId"]) == b"um", "envio em partes devolve a versão")
    r = s.delete_objects(Bucket=B, Delete={"Objects": [{"Key": "mp"}, {"Key": "mp", "VersionId": c["VersionId"]}, {"Key": "b", "VersionId": mk}, {"Key": "a", "VersionId": "ruim"}]})
    d = {(x["Key"], x.get("VersionId")): x for x in r["Deleted"]}
    certo(d[("mp", None)]["DeleteMarker"] and d[("mp", None)]["DeleteMarkerVersionId"] and "DeleteMarker" not in d[("mp", c["VersionId"])] and d[("b", mk)]["DeleteMarkerVersionId"] == mk and [e["Code"] for e in r["Errors"]] == ["NoSuchVersion"] and le("b") == b"b antigo", "apagar vários, com e sem versão")

    liga("Suspended")
    certo(s.put_object(Bucket=B, Key="s", Body=b"1")["VersionId"] == "null", "suspenso: grava como null"); s.put_object(Bucket=B, Key="s", Body=b"2")
    s.put_object(Bucket=B, Key="a", Body=b"suspenso")
    certo(ids(s, B, Prefix="s") == [("s", "null", True, False)] and le("a", VersionId=v1) == b"um" and le("a", VersionId="null") == b"suspenso", "suspenso: só a null é trocada")
    r = s.delete_object(Bucket=B, Key="a")
    certo(r["DeleteMarker"] and r["VersionId"] == "null" and le("a", VersionId=v1) == b"um", "suspenso: apagar deixa marcador null")
    liga("Enabled")

    def ch(nivel):
        r = cli("chave", "criar", "--nome", "v", "--baldes", B, "--nivel", nivel)
        return cliente(ak=re.search(r"Acesso:\s+(\S+)", r)[1], sk=re.search(r"Segredo:\s+(\S+)", r)[1])
    l, e = ch("leitura"), ch("escrita"); N = "AccessDenied"
    certo(l.get_object(Bucket=B, Key="a", VersionId=v1)["Body"].read() == b"um" and ids(l, B) == ids(s, B) and l.get_bucket_versioning(Bucket=B)["Status"] == "Enabled", "chave de leitura vê versões")
    certo(erro(lambda: l.delete_object(Bucket=B, Key="a", VersionId=v1), N) and erro(lambda: l.delete_objects(Bucket=B, Delete={"Objects": [{"Key": "a", "VersionId": v1}]}), N), "chave de leitura não apaga versões")
    certo(all(erro(lambda: c.put_bucket_versioning(Bucket=B, VersioningConfiguration={"Status": "Suspended"}), N) for c in (l, e)), "só o administrador muda o versionamento")
    certo(erro(lambda: e.list_object_versions(Bucket="docs"), N) and erro(lambda: e.copy_object(Bucket=B, Key="roubo", CopySource={"Bucket": "docs", "Key": "segredo", "VersionId": "null"}), N), "versões de outro balde ficam fora de alcance")
    cli("balde", "publico", B)
    certo(http(f"{base}/{B}/s")[0] == 200 and http(f"{base}/{B}/s?versionId=null")[0] == http(f"{base}/{B}?versions")[0] == http(f"{base}/{B}/a?versionId={v1}")[0] == 403, "balde público não mostra versões antigas"); cli("balde", "privado", B)

    s.create_bucket(Bucket="some"); s.put_bucket_versioning(Bucket="some", VersioningConfiguration={"Status": "Enabled"}); antes = len(blobs(0, 1))
    for i in range(5): s.put_object(Bucket="some", Key="x", Body=os.urandom(1000))
    s.delete_object(Bucket="some", Key="x")
    certo(len(blobs(0, 1)) == antes + 5 and "KeyCount" in s.list_objects_v2(Bucket="some") and erro(lambda: s.delete_bucket(Bucket="some"), "BucketNotEmpty"), "balde só com versões antigas não é apagado")
    boto3.resource("s3", endpoint_url=base, aws_access_key_id=RAIZ, aws_secret_access_key=SEG, region_name="us-east-1").Bucket("some").object_versions.delete()
    certo(ids(s, "some") == [] and len(blobs(0, 1)) == antes, "apagar todas as versões libera o espaço"); s.delete_bucket(Bucket="some")

    tudo = {(k, v): le(k, VersionId=v) for k, v, _, m in ids(s, B) if not m}; lista = ids(s, B)
    matar(0, 1); ligar(0, 1)
    certo(ids(s, B) == lista and all(le(k, VersionId=v) == d for (k, v), d in tudo.items()), "versões sobrevivem a queda brusca")
    matar(0, 1, signal.SIGTERM)


def etiquetas_cluster(cs):
    """Com um servidor fora. Devolve a conferência para quando ele voltar."""
    B = "nuvem"; ks = [f"o{i}" for i in range(10, 30)]
    for i, k in enumerate(ks): cs[i % 3].put_object_tagging(Bucket=B, Key=k, Tagging=conj({"i": k}))
    cs[0].put_object(Bucket=B, Key="nova", Body=b"x", Tagging="i=nova"); cs[1].put_bucket_tagging(Bucket=B, Tagging=conj({"b": "1"}))
    ver = lambda c: all(tags(c, k, B) == {"i": k} for k in [*ks, "nova"])
    certo(all(ver(c) for c in cs[:3]), "cluster: etiquetar com um servidor fora, e todos veem")
    return lambda c: ver(c) and c.get_bucket_tagging(Bucket=B)["TagSet"] == [{"Key": "b", "Value": "1"}]


def versoes_cluster(cs, n):
    B = "cofre"; cs[0].create_bucket(Bucket=B); le = lambda c, k, **a: c.get_object(Bucket=B, Key=k, **a)["Body"].read()
    ks = [f"k{i}" for i in range(12)]
    for k in ks: cs[0].put_object(Bucket=B, Key=k, Body=b"antigo " + k.encode())
    liga = lambda: cs[0].put_bucket_versioning(Bucket=B, VersioningConfiguration={"Status": "Enabled"})
    certo(erro(liga, "ServiceUnavailable"), "ligar o versionamento exige todos os servidores no ar")
    ligar(3, n); time.sleep(3.5)
    cors = lambda: cs[2].put_bucket_cors(Bucket=B, CORSConfiguration={"CORSRules": [{"AllowedOrigins": ["https://a.br"], "AllowedMethods": ["PUT"]}]})
    ts = [threading.Thread(target=f) for f in (liga, cors)]; [t.start() for t in ts]; [t.join() for t in ts]
    certo(cs[1].get_bucket_versioning(Bucket=B)["Status"] == "Enabled" and cs[1].get_bucket_cors(Bucket=B)["CORSRules"], "cluster: duas mudanças do balde ao mesmo tempo, e as duas valem")
    v = {k: [cs[j].put_object(Bucket=B, Key=k, Body=f"{k} {j}".encode())["VersionId"] for j in range(4)] for k in ks}
    certo(all(le(c, k) == f"{k} 3".encode() and le(c, k, VersionId="null") == b"antigo " + k.encode() for c in cs for k in ks), "cluster: ligar vale em todos os servidores, e nada antigo se perde")
    matar(2, n)
    for k in ks: cs[0].delete_object(Bucket=B, Key=k, VersionId=v[k][3])
    for k in ks[:6]: cs[1].delete_object(Bucket=B, Key=k)
    certo(all(le(cs[1], k) == f"{k} 2".encode() for k in ks[6:]) and all(erro(lambda: le(cs[3], k), "NoSuchKey") for k in ks[:6]), "cluster: um fora, apagar versão e criar marcador")
    ligar(2, n); lista = ids(cs[0], B)
    certo(len(lista) == 12 * 4 + 6, "cluster: listar versões")
    q = []
    while len(q) < 6 or len(set(q[-6:])) > 1: time.sleep(1); q.append(sum(len(blobs(i, n)) for i in range(n)))  # espera o reparo sossegar
    matar(0, n)
    certo(all(ids(cs[i], B) == lista for i in (1, 2, 3)), "cluster: quem voltou conhece as mesmas versões")
    certo(all(le(cs[2], k) == f"{k} 2".encode() and erro(lambda: le(cs[2], k, VersionId=v[k][3]), "NoSuchVersion") for k in ks[6:]) and all(le(cs[2], k, VersionId=x) == f"{k} {j}".encode() for k in ks for j, x in enumerate(v[k][:3])), "cluster: versão apagada não ressuscita, e as outras estão inteiras")


def cedo(cs, n):
    """Um servidor cai antes de a mudança de servidores terminar."""
    cs[0].put_object(Bucket="nuvem", Key="cedo", Body=b"um")
    matar(1, n)
    certo("Mudança de servidores: em andamento" in cli("estado", n=n), "mudança de servidores: estado mostra que não terminou")
    for i in (0, 2, 3):
        cs[i].put_object(Bucket="nuvem", Key="cedo", Body=b"%d" % i)
        certo(cs[2 if i == 0 else 0].get_object(Bucket="nuvem", Key="cedo")["Body"].read() == b"%d" % i, f"mudança de servidores, um fora: grava e lê ({i})")
        u = cs[i].create_multipart_upload(Bucket="nuvem", Key="cedo")["UploadId"]
        p = [{"PartNumber": 1, "ETag": cs[i].upload_part(Bucket="nuvem", Key="cedo", UploadId=u, PartNumber=1, Body=b"partes %d" % i)["ETag"]}]
        cs[i].complete_multipart_upload(Bucket="nuvem", Key="cedo", UploadId=u, MultipartUpload={"Parts": p})
        certo(cs[2 if i == 0 else 0].get_object(Bucket="nuvem", Key="cedo")["Body"].read() == b"partes %d" % i, f"mudança de servidores, um fora: envio em partes ({i})")
        try: cs[i].list_objects_v2(Bucket="nuvem"); e = "listou"
        except ClientError as x: e = x.response["Error"]["Code"] + x.response["Error"]["Message"]
        certo("ServiceUnavailable" in e and "ainda não terminou" in e, f"mudança de servidores, um fora: listar diz o motivo ({i})")
    ligar(1, n, PAIOL_REPARO_SEGUNDOS="600")
    time.sleep(3.5)  # os outros o dão por fora do ar por 3 s
    certo(all([o["Key"] for o in c.list_objects_v2(Bucket="nuvem")["Contents"]] == ["cedo"] for c in cs), "mudança de servidores: o servidor voltou e tudo lista")
    cs[1].delete_object(Bucket="nuvem", Key="cedo")


def daqui(**d): return datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0) + datetime.timedelta(**d)


def trava(s, base):
    ligar(0, 1)
    B, N = "arquivo-morto", "AccessDenied"; s.create_bucket(Bucket=B, ObjectLockEnabledForBucket=True)
    conf = lambda b=B, c=s: c.get_object_lock_configuration(Bucket=b)["ObjectLockConfiguration"]
    certo(conf() == {"ObjectLockEnabled": "Enabled"} and s.get_bucket_versioning(Bucket=B)["Status"] == "Enabled", "criar balde com trava já liga o versionamento")
    certo(erro(lambda: s.put_bucket_versioning(Bucket=B, VersioningConfiguration={"Status": "Suspended"}), "InvalidBucketState"), "balde com trava não suspende o versionamento")
    regra = lambda b=B, c=s, **r: c.put_object_lock_configuration(Bucket=b, ObjectLockConfiguration={"ObjectLockEnabled": "Enabled", **({"Rule": {"DefaultRetention": r}} if r else {})})
    s.create_bucket(Bucket="comum")
    certo(erro(lambda: conf("comum"), "ObjectLockConfigurationNotFoundError") and erro(lambda: regra("comum"), "InvalidBucketState"), "ligar a trava exige versionamento")
    s.put_object(Bucket="comum", Key="velho", Body=b"velho"); s.put_bucket_versioning(Bucket="comum", VersioningConfiguration={"Status": "Enabled"})
    certo(erro(lambda: s.get_object_retention(Bucket="comum", Key="velho"), "InvalidRequest") and erro(lambda: s.put_object_legal_hold(Bucket="comum", Key="velho", LegalHold={"Status": "ON"}), "InvalidRequest") and erro(lambda: s.put_object(Bucket="comum", Key="n", Body=b"", ObjectLockLegalHoldStatus="ON"), "InvalidRequest") and erro(lambda: s.create_multipart_upload(Bucket="comum", Key="n", ObjectLockLegalHoldStatus="ON"), "InvalidRequest"), "pedir trava em balde sem ela dá erro")
    regra("comum"); s.put_object_legal_hold(Bucket="comum", Key="velho", LegalHold={"Status": "ON"}); s.put_object(Bucket="comum", Key="velho", Body=b"novo")
    certo(erro(lambda: s.delete_object(Bucket="comum", Key="velho", VersionId="null"), N) and s.get_object(Bucket="comum", Key="velho", VersionId="null")["Body"].read() == b"velho", "ligar em balde existente e travar arquivo de antes")

    poe = lambda k, d=b"x", c=s, **a: c.put_object(Bucket=B, Key=k, Body=d, **a)["VersionId"]
    ret = lambda k, m, d, c=s, **a: c.put_object_retention(Bucket=B, Key=k, Retention={"Mode": m, "RetainUntilDate": d} if m else {}, **a)
    ver = lambda k, c=s, **a: (lambda r: (r["Mode"], r["RetainUntilDate"]))(c.get_object_retention(Bucket=B, Key=k, **a)["Retention"])
    hold = lambda k, st, c=s, **a: c.put_object_legal_hold(Bucket=B, Key=k, LegalHold={"Status": st}, **a)
    apaga = lambda k, v, c=s, **a: c.delete_object(Bucket=B, Key=k, VersionId=v, **a)
    G, C, F = "GOVERNANCE", "COMPLIANCE", {"BypassGovernanceRetention": True}; d1, d2, d3 = daqui(days=1), daqui(days=2), daqui(days=3)
    v = poe("livre")
    certo(erro(lambda: ver("livre"), "NoSuchObjectLockConfiguration") and erro(lambda: s.get_object_legal_hold(Bucket=B, Key="livre"), "NoSuchObjectLockConfiguration") and "ObjectLockMode" not in s.head_object(Bucket=B, Key="livre"), "arquivo sem trava")
    certo(erro(lambda: ver("nao-ha"), "NoSuchKey") and erro(lambda: ver("livre", VersionId="f" * 32), "NoSuchVersion") and erro(lambda: hold("livre", "ON", VersionId="f" * 32), "NoSuchVersion"), "trava de arquivo ou versão que não existe")
    apaga("livre", v)
    v = poe("gov", b"g"); ret("gov", G, d2)
    h = s.head_object(Bucket=B, Key="gov"); g = s.get_object(Bucket=B, Key="gov")
    certo(ver("gov") == (G, d2) == ver("gov", VersionId=v) and all((x["ObjectLockMode"], x["ObjectLockRetainUntilDate"]) == (G, d2) for x in (h, g)), "retenção aparece na consulta e no download")
    certo(erro(lambda: apaga("gov", v), N) and erro(lambda: ret("gov", G, d1), N) and erro(lambda: ret("gov", None, None), N) and erro(lambda: ret("gov", C, d3), N) and ver("gov") == (G, d2), "GOVERNANCE: não apaga, encurta, tira nem troca")
    ret("gov", G, d3); certo(ver("gov") == (G, d3), "GOVERNANCE: estender pode")
    ret("gov", G, d1, **F); certo(ver("gov") == (G, d1), "GOVERNANCE: o administrador encurta pedindo")
    ret("gov", None, None, **F); certo(erro(lambda: ver("gov"), "NoSuchObjectLockConfiguration"), "GOVERNANCE: o administrador tira pedindo")
    ret("gov", G, d1); apaga("gov", v, **F); certo(erro(lambda: s.get_object(Bucket=B, Key="gov"), "NoSuchKey"), "GOVERNANCE: o administrador apaga pedindo")
    v = poe("comp", b"c", ObjectLockMode=C, ObjectLockRetainUntilDate=d2)
    certo(ver("comp") == (C, d2) and all(erro(f, N) for a in ({}, F) for f in (lambda: apaga("comp", v, **a), lambda: ret("comp", C, d1, **a), lambda: ret("comp", G, d3, **a), lambda: ret("comp", None, None, **a))), "COMPLIANCE: nem o administrador apaga, encurta, troca ou tira")
    ret("comp", C, d3); certo(ver("comp") == (C, d3), "COMPLIANCE: estender pode")
    v2 = poe("comp", b"c2"); mk = s.delete_object(Bucket=B, Key="comp")
    certo(mk["DeleteMarker"] and erro(lambda: s.get_object(Bucket=B, Key="comp"), "NoSuchKey") and s.get_object(Bucket=B, Key="comp", VersionId=v)["Body"].read() == b"c", "travado: sobrescrever e apagar só escondem")
    certo(erro(lambda: ver("comp"), "NoSuchKey") and erro(lambda: ver("comp", VersionId=mk["VersionId"]), "MethodNotAllowed") and erro(lambda: hold("comp", "ON", VersionId=mk["VersionId"]), "MethodNotAllowed"), "marcador não tem trava")
    r = s.delete_objects(Bucket=B, Delete={"Objects": [{"Key": "comp", "VersionId": x} for x in (v, v2, mk["VersionId"])]}, **F)
    certo([(e["VersionId"], e["Code"]) for e in r["Errors"]] == [(v, N)] and len(r["Deleted"]) == 2 and s.get_object(Bucket=B, Key="comp")["Body"].read() == b"c", "apagar vários: só a travada fica")
    v = poe("guarda", ObjectLockLegalHoldStatus="ON")
    certo(s.get_object_legal_hold(Bucket=B, Key="guarda")["LegalHold"]["Status"] == "ON" == s.head_object(Bucket=B, Key="guarda")["ObjectLockLegalHoldStatus"] and erro(lambda: apaga("guarda", v, **F), N), "guarda legal impede apagar")
    ret("guarda", G, d1); hold("guarda", "OFF")
    certo(erro(lambda: apaga("guarda", v), N) and s.get_object_legal_hold(Bucket=B, Key="guarda")["LegalHold"]["Status"] == "OFF", "guarda legal e retenção são independentes"); apaga("guarda", v, **F)
    ruins = [(lambda: ret("comp", C, daqui(days=-1)), "InvalidArgument"), (lambda: ret("comp", "OUTRO", d1), "MalformedXML"), (lambda: hold("comp", "TALVEZ"), "MalformedXML"), (lambda: poe("r", ObjectLockMode=C), "InvalidArgument"), (lambda: poe("r", ObjectLockRetainUntilDate=d1), "InvalidArgument"), (lambda: poe("r", ObjectLockMode=C, ObjectLockRetainUntilDate=daqui(days=-1)), "InvalidArgument"),
             (lambda: regra(Mode=C, Days=0), "InvalidRetentionPeriod"), (lambda: regra(Mode=C, Days=1, Years=1), "MalformedXML"), (lambda: regra(Mode="X", Days=1), "MalformedXML")]
    certo(all(erro(f, c) for f, c in ruins) and conf() == {"ObjectLockEnabled": "Enabled"} and erro(lambda: s.head_object(Bucket=B, Key="r"), "404"), "trava inválida é recusada, e nada é gravado")
    url = s.generate_presigned_url("put_object", Params={"Bucket": B, "Key": "semsoma", "ObjectLockLegalHoldStatus": "ON"}, ExpiresIn=60)
    certo(http(url, "PUT", b"x", **{"x-amz-object-lock-legal-hold": "ON"})[0] in (400, 403) and erro(lambda: s.head_object(Bucket=B, Key="semsoma"), "404"), "envio com trava sem soma de verificação é recusado")

    regra(Mode=G, Days=5); certo(conf()["Rule"] == {"DefaultRetention": {"Mode": G, "Days": 5}}, "regra padrão do balde")
    poe("p1"); poe("p2", ObjectLockMode=C, ObjectLockRetainUntilDate=daqui(seconds=3)); h = s.head_object(Bucket=B, Key="p1")
    certo(ver("p1")[0] == G and abs(ver("p1")[1] - h["LastModified"] - datetime.timedelta(days=5)).total_seconds() < 2 and ver("p2")[0] == C and ver("comp") == (C, d3), "regra padrão vale para gravações novas, e a pedida vence a padrão")
    s.copy_object(Bucket=B, Key="copia", CopySource={"Bucket": B, "Key": "comp"}); s.copy_object(Bucket=B, Key="copia2", CopySource={"Bucket": B, "Key": "comp"}, ObjectLockMode=C, ObjectLockRetainUntilDate=d1, MetadataDirective="REPLACE"); s.copy_object(Bucket="comum", Key="copia", CopySource={"Bucket": B, "Key": "comp"})
    certo(ver("copia")[0] == G and ver("copia2") == (C, d1) and erro(lambda: s.get_object_retention(Bucket="comum", Key="copia"), "NoSuchObjectLockConfiguration"), "cópia não herda a trava da origem")
    def partes(k, **a):
        u = s.create_multipart_upload(Bucket=B, Key=k, **a)["UploadId"]; e = s.upload_part(Bucket=B, Key=k, UploadId=u, PartNumber=1, Body=b"1")["ETag"]
        return s.complete_multipart_upload(Bucket=B, Key=k, UploadId=u, MultipartUpload={"Parts": [{"PartNumber": 1, "ETag": e}]})["VersionId"]
    m1, m2 = partes("mp1"), partes("mp2", ObjectLockMode=C, ObjectLockRetainUntilDate=d2, ObjectLockLegalHoldStatus="ON")
    certo(ver("mp1")[0] == G and ver("mp2") == (C, d2) and s.head_object(Bucket=B, Key="mp2")["ObjectLockLegalHoldStatus"] == "ON" and erro(lambda: apaga("mp1", m1), N) and erro(lambda: apaga("mp2", m2, **F), N), "envio em partes com trava")
    s.put_object_tagging(Bucket=B, Key="mp2", Tagging=conj({"a": "b"})); certo(ver("mp2") == (C, d2) and tags(s, "mp2", B) == {"a": "b"}, "etiquetar um travado não mexe na trava")
    v = s.head_object(Bucket=B, Key="p2")["VersionId"]; certo(erro(lambda: apaga("p2", v, **F), N), "ainda no prazo"); time.sleep(3.2)
    apaga("p2", v); certo(erro(lambda: s.head_object(Bucket=B, Key="p2"), "404"), "vencido o prazo, pode apagar")
    regra(); certo("Rule" not in conf(), "tirar a regra padrão mantém a trava ligada")

    def ch(nivel):
        r = cli("chave", "criar", "--nome", "t", "--baldes", B, "--nivel", nivel)
        return cliente(ak=re.search(r"Acesso:\s+(\S+)", r)[1], sk=re.search(r"Segredo:\s+(\S+)", r)[1])
    l, e = ch("leitura"), ch("escrita")
    certo(ver("comp", l) == (C, d3) and erro(lambda: ret("comp", C, daqui(days=9), l), N) and erro(lambda: hold("comp", "ON", l), N), "chave de leitura só vê a trava")
    v = poe("app", c=e); ret("app", G, d2, e); hold("app", "ON", e); hold("app", "OFF", e)
    certo(ver("app", e) == (G, d2), "chave de escrita trava")
    certo(erro(lambda: apaga("app", v, e, **F), N) and erro(lambda: ret("app", G, d1, e, **F), N) and [x["Code"] for x in e.delete_objects(Bucket=B, Delete={"Objects": [{"Key": "app", "VersionId": v}]}, **F)["Errors"]] == [N], "chave de escrita não passa por cima de GOVERNANCE")
    certo(erro(lambda: regra(c=e), N) and erro(lambda: regra(c=l), N) and conf(c=l), "só o administrador muda a trava do balde")
    cli("balde", "publico", B); st, _, hd = http(f"{base}/{B}/comp"); cli("balde", "privado", B)
    certo(st == 200 and not [k for k in hd if "lock" in k.lower()], "balde público não revela a trava")
    boto3.resource("s3", endpoint_url=base, aws_access_key_id=RAIZ, aws_secret_access_key=SEG, region_name="us-east-1").Bucket(B).object_versions.delete()
    certo(erro(lambda: s.delete_bucket(Bucket=B), "BucketNotEmpty") and "vazio" in cli("balde", "remover", B) and s.get_object(Bucket=B, Key="comp")["Body"].read() == b"c", "balde com versões travadas não é removido")
    matar(0, 1); ligar(0, 1)
    certo(ver("comp") == (C, d3) and ver("mp2") == (C, d2) and erro(lambda: apaga("mp2", m2, **F), N), "travas sobrevivem a queda brusca")
    matar(0, 1, signal.SIGTERM)


def travas(c, B):
    """Tudo o que está travado: {(chave, versão): (conteúdo, modo, data, guarda)}, conferindo que não apaga."""
    r = {}
    for k, v, _, m in ids(c, B):
        if m: continue
        g = c.get_object(Bucket=B, Key=k, VersionId=v)
        r[k, v] = (g["Body"].read(), g.get("ObjectLockMode"), g.get("ObjectLockRetainUntilDate"), g.get("ObjectLockLegalHoldStatus"))
        if g.get("ObjectLockMode") == "COMPLIANCE" or g.get("ObjectLockLegalHoldStatus") == "ON":
            if not erro(lambda: c.delete_object(Bucket=B, Key=k, VersionId=v, BypassGovernanceRetention=True), "AccessDenied"): return "apagou " + k
    return r


def trava_cluster(cs, n):
    ligar(0, n); time.sleep(3.5); B, C = "cofre", "COMPLIANCE"; d1, d2 = daqui(days=1), daqui(days=2)
    regra = lambda **r: cs[1].put_object_lock_configuration(Bucket=B, ObjectLockConfiguration={"ObjectLockEnabled": "Enabled", "Rule": {"DefaultRetention": r}})
    matar(3, n); certo(erro(lambda: regra(Mode=C, Days=1), "ServiceUnavailable"), "ligar a trava exige todos os servidores no ar")
    ligar(3, n); time.sleep(3.5); regra(Mode=C, Days=1)
    vs = {i: cs[i % 4].put_object(Bucket=B, Key=f"t{i}", Body=str(i).encode())["VersionId"] for i in range(12)}
    certo(all(cs[(i + 1) % 4].get_object_retention(Bucket=B, Key=f"t{i}")["Retention"]["Mode"] == C for i in vs), "cluster: a regra padrão vale em todos os servidores")
    for _ in range(30):  # travar o de antes do versionamento pede os donos em dia
        try: cs[2].put_object_legal_hold(Bucket=B, Key="k7", VersionId="null", LegalHold={"Status": "ON"}); break
        except ClientError: time.sleep(1)
    matar(2, n)
    for i in vs: cs[(i % 2) * 3].put_object_retention(Bucket=B, Key=f"t{i}", Retention={"Mode": C, "RetainUntilDate": d2})
    # etiquetar, encurtar, estender e apagar ao mesmo tempo, por servidores diferentes
    d3, erros = daqui(days=3), []
    def tenta(f, pode):
        try: f(); pode or erros.append("passou")
        except ClientError as e: e.response["Error"]["Code"] in ("AccessDenied", "ServiceUnavailable") or erros.append(str(e))
    ts = []
    for i, v in vs.items():
        for j, (f, pode) in enumerate([(lambda c, k, v: c.put_object_tagging(Bucket=B, Key=k, VersionId=v, Tagging=conj({"a": "1"})), True), (lambda c, k, v: c.put_object_retention(Bucket=B, Key=k, VersionId=v, Retention={"Mode": C, "RetainUntilDate": d1}, BypassGovernanceRetention=True), False),
                                       (lambda c, k, v: c.put_object_retention(Bucket=B, Key=k, VersionId=v, Retention={"Mode": C, "RetainUntilDate": d3}), True), (lambda c, k, v: c.delete_object(Bucket=B, Key=k, VersionId=v, BypassGovernanceRetention=True), False)]):
            ts.append(threading.Thread(target=tenta, args=(lambda f=f, c=cs[(0, 1, 3)[(i + j) % 3]], k=f"t{i}", v=v: f(c, k, v), pode)))
    [t.start() for t in ts]; [t.join() for t in ts]
    r = travas(cs[0], B)
    certo(not erros and all(r[f"t{i}", v][:2] == (str(i).encode(), C) and r[f"t{i}", v][2] in (d2, d3) for i, v in vs.items()), f"cluster: ninguém encurta nem apaga travados, nem ao mesmo tempo {erros[:2]}")
    certo(r["k7", "null"][0] == b"antigo k7" and r["k7", "null"][3] == "ON", "cluster: arquivo de antes do versionamento travado")
    ligar(2, n); q = []
    while len(q) < 6 or len(set(q[-6:])) > 1: time.sleep(1); q.append(sum(len(blobs(i, n)) for i in range(n)))
    matar(0, n); certo(travas(cs[2], B) == r, "cluster: quem voltou conhece as travas")


def cluster():
    n = 4
    for i in range(n): ligar(i, n, PAIOL_REPARO_SEGUNDOS="600")  # a mudança de servidores demora a terminar
    cs = [cliente(i, n) for i in range(n)]
    cs[0].create_bucket(Bucket="nuvem")
    cedo(cs, n)
    for i in range(n): matar(i, n); ligar(i, n)
    assentar(n)
    certo(True, "estado mostra o fim da mudança de servidores")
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

    todos_no_ar(n)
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
    ver = etiquetas_cluster(cs)
    versoes_cluster(cs, n)  # traz de volta o servidor 3 e termina sem o 0
    certo(ver(cs[3]), "cluster: quem voltou conhece as etiquetas")
    trava_cluster(cs, n)
    print(cli("estado", i=0, n=n))


def expansao():
    """Um servidor vira três, sem perder nada."""
    d = f"{TMP}/c1/0"
    ligar(0, 1); s = cliente()
    lv = lambda c: {(k, v, a, m): None if m else c.get_object(Bucket="cofre", Key=k, VersionId=v)["Body"].read() for k, v, a, m in ids(c, "cofre")}
    vers = lv(s); etq = lambda c: ({k: tags(c, k) for k in ("a", "c2", "mp", "v", "link")}, tags(c, "b", VersionId="null"), c.get_bucket_tagging(Bucket="etiq")["TagSet"]); etiqs = etq(s); trv = travas(s, "arquivo-morto"), travas(s, "comum")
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
    assentar(3)
    matar(0, 3)  # o servidor original some
    certo({x["Key"]: c.get_object(Bucket="fotos", Key=x["Key"])["Body"].read() for x in c.list_objects_v2(Bucket="fotos")["Contents"]} == antes, "de 1 para 3 servidores: dados migrados, original pode cair")
    certo(len(vers) > 5 and lv(c) == vers, "de 1 para 3 servidores: versões migradas")
    certo(etiqs[0]["v"] == {"n": "fim"} and etq(c) == etiqs, "de 1 para 3 servidores: etiquetas migradas")
    certo(len(trv[0]) > 3 and trv[1]["velho", "null"][3] == "ON" and (travas(c, "arquivo-morto"), travas(c, "comum")) == trv, "de 1 para 3 servidores: travas migradas")


try:
    ligar(0, 1)
    s = cliente(); base = "http://127.0.0.1:9200"
    basico(s, base); etiquetas(s, base); seguranca(s, base); versoes(s, base); trava(s, base); cluster(); expansao()
    logs = "".join(open(f"{TMP}/{f}").read() for f in os.listdir(TMP) if f.startswith("log"))
    certo("falha inesperada" not in logs and "DATA RACE" not in logs, "nenhuma falha inesperada nos registros")
    certo(SEG not in logs and "X-Amz-Signature" not in logs, "registros não vazam segredos")
    print(f"\n{ok} verificações passaram")
finally:
    for p in procs.values(): p.kill()
    if "--manter" in sys.argv: print(TMP)
    else: shutil.rmtree(TMP, ignore_errors=True)
