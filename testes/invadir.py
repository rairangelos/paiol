"""Teste de invasão contra uma instância local e descartável do Paiol.

    pip install boto3
    go build -o paiol . && python3 testes/invadir.py ./paiol
"""
import base64, hashlib, hmac, io, json, os, random, re, shutil, socket, subprocess, sys, tempfile, threading, time, urllib.parse as up
import boto3
from botocore.auth import S3SigV4Auth, S3SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from botocore.credentials import Credentials

BIN = os.path.abspath(sys.argv[1])
TMP = tempfile.mkdtemp(prefix="invadir-")
P, PI, PI2 = 9777, 9778, 9779
ROOT, SEG, MESTRA = "raiz-teste", "s" * 40, "ab" * 32
ENV = {"PATH": os.environ["PATH"], "PAIOL_DADOS": TMP + "/d", "PAIOL_PORTA": f"127.0.0.1:{P}", "PAIOL_ACESSO": ROOT, "PAIOL_SEGREDO": SEG,
       "PAIOL_CHAVE_MESTRA": MESTRA, "PAIOL_MIN_LIVRE_MB": "10", "PAIOL_MAX_PEDIDOS": "20",
       "PAIOL_SERVIDORES": f"http://127.0.0.1:{PI},http://127.0.0.1:{PI2}", "PAIOL_ESTE_SERVIDOR": f"http://127.0.0.1:{PI}", "PAIOL_PORTA_INTERNA": f"127.0.0.1:{PI}", "PAIOL_COPIAS": "1"}
ENV2 = {**ENV, "PAIOL_DADOS": TMP + "/d2", "PAIOL_PORTA": "127.0.0.1:9780", "PAIOL_ESTE_SERVIDOR": f"http://127.0.0.1:{PI2}", "PAIOL_PORTA_INTERNA": f"127.0.0.1:{PI2}"}
log = open(TMP + "/log", "a")
procs = [subprocess.Popen([BIN, "servir"], env=e, stdout=log, stderr=log) for e in (ENV, ENV2)]
time.sleep(1.5)
falhas, n = [], 0


def resiste(cond, nome):
    global n
    n += 1
    print("resistiu " if cond else "VULNERÁVEL", nome, flush=True)
    if not cond: falhas.append(nome)


def bruto(dados, porta=P, espera=5):
    s = socket.create_connection(("127.0.0.1", porta), 5); s.settimeout(espera)
    s.sendall(dados if isinstance(dados, bytes) else dados.encode())
    r = b""
    try:
        while True:
            b = s.recv(65536)
            if not b: break
            r += b
    except (socket.timeout, ConnectionError): pass
    s.close()
    return r


def st(r):
    m = re.match(rb"HTTP/1\.1 (\d+)", r)
    return int(m[1]) if m else 0


def assinar(ak, sk, metodo, caminho, corpo=b"", cab=None):
    """Assina o caminho exatamente como escrito, sem limpar nada."""
    r = AWSRequest(metodo, f"http://127.0.0.1:{P}{caminho}", data=corpo, headers=cab or {})
    S3SigV4Auth(Credentials(ak, sk), "s3", "us-east-1").add_auth(r)
    return dict(r.headers.items())


def pedir(metodo, caminho, cab=None, corpo=b"", **k):
    h = {"Host": f"127.0.0.1:{P}", "Connection": "close", **({"Content-Length": str(len(corpo))} if corpo or metodo in ("PUT", "POST") else {}), **(cab or {})}
    return bruto(f"{metodo} {caminho} HTTP/1.1\r\n".encode() + b"".join(f"{a}: {b}\r\n".encode() for a, b in h.items()) + b"\r\n" + corpo, **k)


def como(q, metodo, caminho, corpo=b"", cab=None):
    return pedir(metodo, caminho, assinar(*q, metodo, caminho, corpo, cab), corpo)


def cli(*a):
    r = subprocess.run([BIN, *a], env=ENV, capture_output=True, text=True)
    return r.stdout + r.stderr


def chave(baldes, nivel):
    r = cli("chave", "criar", "--nome", "t", "--baldes", baldes, "--nivel", nivel)
    return re.search(r"Acesso:\s+(\S+)", r)[1], re.search(r"Segredo:\s+(\S+)", r)[1]


def rss():
    return int(re.search(r"VmRSS:\s+(\d+)", open(f"/proc/{procs[0].pid}/status").read())[1]) // 1024


def vivo():
    r = como(RAIZ, "GET", "/docs/segredo")
    return st(r) == 200 and b"ULTRASSECRETO" in r


RAIZ = (ROOT, SEG)
s = boto3.client("s3", endpoint_url=f"http://127.0.0.1:{P}", aws_access_key_id=ROOT, aws_secret_access_key=SEG, region_name="us-east-1", config=Config(s3={"addressing_style": "path"}, signature_version="s3v4", proxies={}))
try:
    for b in ("docs", "fotos", "publico"): s.create_bucket(Bucket=b)
    s.put_object(Bucket="docs", Key="segredo", Body=b"ULTRASSECRETO")
    s.put_object(Bucket="fotos", Key="a", Body=b"a" * 100)
    s.put_object(Bucket="publico", Key="grande", Body=os.urandom(30 << 20))
    cli("balde", "publico", "publico")
    LER, ESC = chave("fotos", "leitura"), chave("fotos", "escrita")

    print("\n== Falsificação de assinatura")
    h = assinar(*RAIZ, "GET", "/docs/segredo")
    resiste(vivo(), "(controle) o pedido legítimo funciona")
    resiste(st(pedir("DELETE", "/docs/segredo", h)) == 403, "trocar o método")
    resiste(st(pedir("GET", "/docs/outro", h)) == 403, "trocar o caminho")
    resiste(st(pedir("GET", "/docs/segredo?acl", h)) == 403, "acrescentar parâmetro")
    resiste(st(pedir("GET", "/docs/segredo", {**h, "X-Amz-Meta-X": "1"})) == 403, "injetar cabeçalho x-amz não assinado")
    for nome, a in {"assinatura vazia": re.sub("Signature=.*", "Signature=", h["Authorization"]), "sem assinatura": re.sub(", Signature=.*", "", h["Authorization"]),
                    "algoritmo none": h["Authorization"].replace("AWS4-HMAC-SHA256", "none"), "sem assinar o host": h["Authorization"].replace("SignedHeaders=host;", "SignedHeaders="),
                    "chave vazia": re.sub("Credential=[^/]*", "Credential=", h["Authorization"]), "outro serviço": h["Authorization"].replace("/s3/", "/iam/")}.items():
        resiste(st(pedir("GET", "/docs/segredo", {**h, "Authorization": a})) in (400, 403), nome)
    h = assinar(*RAIZ, "PUT", "/docs/x", b"bom")
    resiste(st(pedir("PUT", "/docs/x", h, b"mau")) == 400, "trocar o conteúdo de um envio assinado")
    velho = {**h, "X-Amz-Date": "20200101T000000Z"}
    resiste(st(pedir("PUT", "/docs/x", velho, b"bom")) in (400, 403), "reutilizar pedido antigo")

    print("\n== Links assinados")
    def link(metodo, cam, q=RAIZ, exp=60):
        r = AWSRequest(metodo, f"http://127.0.0.1:{P}{cam}"); S3SigV4QueryAuth(Credentials(*q), "s3", "us-east-1", expires=exp).add_auth(r)
        return r.url.split(str(P), 1)[1]
    l = link("PUT", "/fotos/alvo", ESC)
    resiste(st(pedir("PUT", l, {"X-Amz-Copy-Source": "/docs/segredo"})) == 403, "transformar link de envio em cópia de outro balde")
    l = link("GET", "/fotos/a")
    resiste(st(pedir("GET", l + "&response-content-type=text/html")) == 403, "forçar text/html num link alheio")
    resiste(st(pedir("GET", l.replace("X-Amz-Expires=60", "X-Amz-Expires=604800"))) == 403, "esticar a validade")
    resiste(st(pedir("GET", link("GET", "/fotos/a", exp=99999999))) == 400, "validade acima de 7 dias")
    resiste(st(pedir("GET", l.replace("X-Amz-Signature", "X-Amz-Signaturf"))) in (400, 403), "remover a assinatura do link")

    print("\n== Fuga do balde com chave restrita")
    for c in ("/fotos/../docs/segredo", "/fotos/%2e%2e/docs/segredo", "/fotos/..%2fdocs/segredo", "//docs/segredo", "/fotos%2f..%2fdocs/segredo", "/fotos/%00/../docs/segredo", "/docs%00fotos/segredo", "/./docs/segredo", "/FOTOS/../docs/segredo", "/docs/segredo", "/_chaves/x", "/_chaves/?list-type=2", "/_partes?list-type=2", "/%5fchaves"):
        for q in (ESC, None):
            dec = up.unquote(c)
            r = pedir("GET", c, {k: v for k, v in assinar(*q, "GET", c).items()} if q else None)
            if b"ULTRASSECRETO" in r or b"segredo\":" in r or st(r) in (0, 200, 500): resiste(False, f"{c} ({'chave' if q else 'anônimo'}) -> {st(r)}")
    resiste(True, "14 caminhos maliciosos, com e sem chave")
    resiste(b"ULTRASSECRETO" not in pedir("GET", "/segredo", {"Host": "docs.127.0.0.1"}), "escolher balde pelo cabeçalho Host")

    print("\n== Escalada de privilégio")
    u = s.create_multipart_upload(Bucket="docs", Key="m")["UploadId"]
    s.upload_part(Bucket="docs", Key="m", UploadId=u, PartNumber=1, Body=b"ULTRASSECRETO")
    et = hashlib.md5(b"ULTRASSECRETO").hexdigest()
    x = f"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et}</ETag></Part></CompleteMultipartUpload>".encode()
    resiste(st(como(ESC, "POST", f"/fotos/m?uploadId={u}", x)) == 404, "concluir no meu balde um envio de outro balde")
    resiste(st(como(ESC, "GET", f"/fotos/m?uploadId={u}")) == 404, "listar partes de outro balde")
    resiste(st(como(ESC, "GET", "/fotos/m?uploadId=" + up.quote("../../docs/m/" + u, safe=""))) == 404, "uploadId malicioso")
    apagar = b"<Delete><Object><Key>a</Key></Object></Delete>"
    ops = [("PUT", "/fotos/a", b"x"), ("DELETE", "/fotos/a", b""), ("POST", "/fotos?delete", apagar), ("POST", "/fotos/a?uploads", b""), ("PUT", f"/fotos/a?partNumber=1&uploadId={u}", b"x"), ("PUT", "/fotos?cors", b"<a/>"), ("DELETE", "/fotos", b""), ("PUT", "/novo-balde", b""), ("DELETE", f"/fotos/a?uploadId={u}", b"")]
    resiste(all(st(como(LER, *o)) == 403 for o in ops), "chave de leitura tentando 9 tipos de gravação")
    resiste(all(st(como(ESC, *o)) == 403 for o in [("PUT", "/fotos?cors", b"<a/>"), ("DELETE", "/fotos", b""), ("PUT", "/novo-balde", b""), ("PUT", "/docs/a", b""), ("DELETE", "/docs/segredo", b"")]), "chave de escrita tentando administrar")
    adm = json.dumps({"acao": "chave-listar"}).encode()
    resiste(st(como(ESC, "POST", "/_paiol/admin", adm)) == 403 and st(pedir("POST", "/_paiol/admin", None, adm)) == 403, "administração sem ser administrador")
    resiste(st(pedir("POST", "/_paiol/admin", {**assinar(*RAIZ, "POST", "/_paiol/admin", adm), "X-Forwarded-For": "8.8.8.8"}, adm)) == 403, "administração pela internet, mesmo com a senha certa")

    print("\n== Versões")
    s.put_bucket_versioning(Bucket="docs", VersioningConfiguration={"Status": "Enabled"})
    v = s.put_object(Bucket="docs", Key="segredo", Body=b"ULTRASSECRETO")["VersionId"]
    s.put_bucket_versioning(Bucket="fotos", VersioningConfiguration={"Status": "Enabled"})
    cfg = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"
    resiste(all(st(como(q, "PUT", "/fotos?versioning", cfg)) == 403 for q in (LER, ESC)), "desligar o versionamento sem ser administrador")
    resiste(st(como(LER, "DELETE", "/fotos/a?versionId=null")) == 403 and st(como(LER, "POST", "/fotos?delete", b"<Delete><Object><Key>a</Key><VersionId>null</VersionId></Object></Delete>")) == 403, "apagar versão com chave de leitura")
    resiste(all(st(como(ESC, m, c)) == 403 for m, c in [("GET", f"/docs/segredo?versionId={v}"), ("DELETE", f"/docs/segredo?versionId={v}"), ("GET", "/docs?versions"), ("GET", "/docs?versioning")]), "alcançar versões de outro balde")
    r = como(ESC, "PUT", "/fotos/roubo", b"", {"X-Amz-Copy-Source": f"/docs/segredo?versionId={v}"})
    resiste(st(r) == 403 and st(como(ESC, "GET", "/fotos/roubo")) == 404, "copiar versão de outro balde")
    resiste(all(st(pedir("GET", c)) == 403 for c in ("/publico?versions", "/publico/grande?versionId=null", f"/publico/x?versionId={v}")), "versões de balde público, sem credencial")
    ruins = [x for x in ("", up.quote("../../docs", safe=""), "%00", "null%00", "a" * 31, "F" * 32, "a" * 5000, up.quote("null\x00docs\x00segredo")) for m in ("GET", "HEAD", "DELETE") if st(como(ESC, m, "/fotos/a?versionId=" + x)) != 400]
    resiste(not ruins, f"versionId malicioso {ruins[:2]}")
    ruins = [x for x in ("key-marker=..%2Fdocs&version-id-marker=null", "key-marker=%00", "prefix=%00..", "key-marker=%FF&delimiter=%FF", "key-marker=a%00null") if (lambda r: b"docs</Key>" in r or b"segredo" in r or st(r) not in (200, 400))(como(ESC, "GET", "/fotos?versions&" + x))]
    resiste(not ruins, f"marcadores maliciosos na lista de versões {ruins[:2]}")
    resiste(vivo(), "o arquivo atacado continua lá")

    print("\n== Etiquetas")
    ha = b'<!DOCTYPE d [<!ENTITY a "aaaaaaaaaa">' + b"".join(b'<!ENTITY %c "%s">' % (98 + i, b"&%c;" % (97 + i) * 10) for i in range(9)) + b"]>"
    E = lambda d: ("<Tagging><TagSet>" + "".join(f"<Tag><Key>{k}</Key><Value>{x}</Value></Tag>" for k, x in d) + "</TagSet></Tagging>").encode()
    T = E([("dono", "SEGREDO-ETIQ")])
    resiste(all(st(como(RAIZ, "PUT", c, T)) in (200, 204) for c in ("/docs/segredo?tagging", "/docs?tagging", "/publico/grande?tagging", "/publico?tagging", "/fotos/a?tagging")), "(controle) o administrador etiqueta")
    resiste(all(st(pedir(m, c, None, T if m == "PUT" else b"")) == 403 for c in ("/publico/grande?tagging", "/publico/grande?tagging&versionId=null", "/publico?tagging", "/naoexiste/x?tagging", "/publico/naoexiste?tagging") for m in ("GET", "PUT", "DELETE")), "etiquetas de balde público, sem credencial")
    r = pedir("HEAD", "/publico/grande")
    resiste(st(r) == 200 and b"tagging" not in r.lower() and b"tagging-count: 1" in como(RAIZ, "HEAD", "/publico/grande").lower(), "anônimo não descobre que há etiquetas")
    resiste(all(st(como(LER, m, c, T if m == "PUT" else b"")) == 403 for m in ("PUT", "DELETE") for c in ("/fotos/a?tagging", "/fotos/a?tagging&versionId=null", "/fotos?tagging")), "chave de leitura mudando etiquetas")
    resiste(all(st(como(ESC, m, "/fotos?tagging", T if m == "PUT" else b"")) == 403 for m in ("PUT", "DELETE")), "chave de escrita mudando etiquetas de balde")
    rs = [como(q, m, c, T if m == "PUT" else b"") for q in (LER, ESC) for m in ("GET", "PUT", "DELETE") for c in ("/docs/segredo?tagging", f"/docs/segredo?tagging&versionId={v}", "/docs?tagging", "/docs/naoexiste?tagging", "/naoexiste/x?tagging")]
    resiste(all(st(r) == 403 and b"SEGREDO-ETIQ" not in r for r in rs), "etiquetas de outro balde, exista ou não")
    r = como(ESC, "PUT", "/fotos/roubo", b"", {"X-Amz-Copy-Source": "/docs/segredo", "X-Amz-Tagging-Directive": "REPLACE", "X-Amz-Tagging": "a=1"})
    resiste(st(r) == 403, "copiar de outro balde trocando as etiquetas")
    l = link("PUT", "/fotos/alvo", ESC)
    resiste(st(pedir("PUT", l, {"X-Amz-Tagging": "a=1"})) == 403 and st(pedir("PUT", l + "&x-amz-tagging=a%3D1")) == 403 and st(pedir("PUT", l + "&tagging", None, T)) == 403, "pôr etiquetas com um link que não as previa")
    ruins = {"XML bomba": ha + b"<Tagging><TagSet><Tag><Key>&j;</Key><Value>x</Value></Tag></TagSet></Tagging>", "XXE": b'<!DOCTYPE d [<!ENTITY x SYSTEM "file:///etc/passwd">]><Tagging><TagSet><Tag><Key>&x;</Key><Value>x</Value></Tag></TagSet></Tagging>',
             "500 mil níveis": b"<a>" * 500_000, "1 MB": b"<Tagging>" + b" " * (1 << 20), "100 KB de níveis": b"<a>" * 30_000, "mil etiquetas": E([(f"k{i}", "v") for i in range(1000)]), "vazio": b"", "script": E([("a", "&lt;script&gt;")]), "quebra de linha": E([("a", "x&#13;&#10;Set-Cookie: a=1")]), "nulo": E([("a", "x\0")]), "UTF-8 quebrado": E([("a", "x")]).replace(b"x", b"\xff")}
    passou = [k for k, x in ruins.items() for q, c in ((ESC, "/fotos/a?tagging"), (RAIZ, "/fotos?tagging")) if st(como(q, "PUT", c, x)) != 400]
    resiste(not passou, f"XML de etiquetas malicioso {passou}")
    passou = [x for x in ("a=%00", "a=%0d%0aSet-Cookie:x", "a=%ff", "a=%3Cscript%3E", "a=1;b=2", "%", "aws:a=1", "a=" + "x" * 5000, "&".join(f"k{i}=" for i in range(5000))) if st(como(ESC, "PUT", "/fotos/etq", b"x", {"X-Amz-Tagging": x})) != 400]
    resiste(not passou and st(como(ESC, "GET", "/fotos/etq")) == 404, f"cabeçalho de etiquetas malicioso {passou}")
    r = como(LER, "GET", "/fotos/a?tagging")
    resiste(b"SEGREDO-ETIQ" in r and st(r) == 200 and b"a" * 100 in como(LER, "GET", "/fotos/a") and vivo(), "etiquetas e arquivo continuam os mesmos")

    print("\n== Trava de objetos")
    s.create_bucket(Bucket="cofre", ObjectLockEnabledForBucket=True)
    ESCC, LERC = chave("cofre", "escrita"), chave("cofre", "leitura")
    F = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 86400)); F0 = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600))
    tv = s.put_object(Bucket="cofre", Key="comp", Body=b"TRAVADO-C", ObjectLockMode="COMPLIANCE", ObjectLockRetainUntilDate=F)["VersionId"]
    gv = s.put_object(Bucket="cofre", Key="gov", Body=b"TRAVADO-G", ObjectLockMode="GOVERNANCE", ObjectLockRetainUntilDate=F)["VersionId"]
    hv = s.put_object(Bucket="cofre", Key="guarda", Body=b"TRAVADO-H", ObjectLockLegalHoldStatus="ON")["VersionId"]
    TR = {"comp": (tv, b"TRAVADO-C"), "gov": (gv, b"TRAVADO-G"), "guarda": (hv, b"TRAVADO-H")}; FURA = {"X-Amz-Bypass-Governance-Retention": "true"}
    inteiros = lambda: all(d in como(RAIZ, "GET", f"/cofre/{k}?versionId={x}") for k, (x, d) in TR.items())
    md5 = lambda x: {"Content-Md5": base64.b64encode(hashlib.md5(x).digest()).decode()}
    def poe(q, c, x, cab=None): return como(q, "PUT", c, x, {**md5(x), **(cab or {})})
    RT = lambda m, d: f"<Retention><Mode>{m}</Mode><RetainUntilDate>{d}</RetainUntilDate></Retention>".encode()
    HO = lambda x: f"<LegalHold><Status>{x}</Status></LegalHold>".encode()
    resiste(inteiros(), "(controle) os travados estão lá")
    passou = [(k, i) for k, (x, _) in TR.items() for i, (q, cab) in enumerate([(ESCC, {}), (ESCC, FURA), (LERC, FURA), (ESC, FURA), (RAIZ, {})] + ([(RAIZ, FURA)] if k != "gov" else []))
              for r in (como(q, "DELETE", f"/cofre/{k}?versionId={x}", b"", cab), como(q, "POST", "/cofre?delete", f"<Delete><Object><Key>{k}</Key><VersionId>{x}</VersionId></Object></Delete>".encode(), cab)) if st(r) != 403 and b"AccessDenied" not in r]
    resiste(not passou and inteiros(), f"apagar versão travada, um a um ou em lote, com todas as chaves {passou}")
    resiste(st(pedir("DELETE", link("DELETE", f"/cofre/gov?versionId={gv}", ESCC) + "&x-amz-bypass-governance-retention=true")) == 403 and st(pedir("DELETE", link("DELETE", f"/cofre/gov?versionId={gv}&x-amz-bypass-governance-retention=true", ESCC))) == 403 and st(pedir("DELETE", link("DELETE", f"/cofre/gov?versionId={gv}"), FURA)) == 403, "link assinado tentando passar por cima da retenção")
    cs = [(k, x, cab, q) for k, m in (("comp", "COMPLIANCE"), ("gov", "GOVERNANCE")) for q in (ESCC, RAIZ) for cab in ({}, FURA) if not (k == "gov" and q == RAIZ and cab) for x in (RT(m, F0), RT("GOVERNANCE" if k == "comp" else "COMPLIANCE", F), b"<Retention/>")]
    passou = [(k, x) for k, x, cab, q in cs for v2 in ("", f"&versionId={TR[k][0]}") if st(poe(q, f"/cofre/{k}?retention{v2}", x, cab)) != 403]
    resiste(not passou, f"encurtar, trocar ou tirar a retenção {passou[:2]}")
    ruins = [RT("COMPLIANCE", x) for x in ("0001-01-01T00:00:00Z", "9999999-01-01T00:00:00Z", "", "-1", "2099-01-01", "1e9")] + [RT("", F), RT("compliance", F), b"<Retention><Mode>COMPLIANCE</Mode></Retention>", b"", b"<Retention>" + b"<a>" * 5000, ha + b"<Retention>&j;</Retention>", RT("COMPLIANCE", F).replace(b"</Retention>", b"<Outro/></Retention>"), b"<LegalHold><Status>OFF</Status></LegalHold>"]
    passou = [x for x in ruins for k in ("comp", "gov") if st(poe(ESCC, f"/cofre/{k}?retention", x)) not in (400, 403)] + [x for x in (HO("on"), HO(""), HO("OFF\x00"), b"<LegalHold/>", b"", RT("GOVERNANCE", F)) if st(poe(ESCC, "/cofre/guarda?legal-hold", x)) != 400]
    resiste(not passou, f"XML de trava malicioso {passou[:2]}")
    resiste(st(como(ESCC, "PUT", "/cofre/guarda?legal-hold", HO("OFF"))) == 400 and st(como(ESCC, "PUT", "/cofre/guarda?legal-hold", HO("OFF"), md5(b"x"))) == 400, "tirar a guarda sem soma ou com soma errada")
    x = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"
    cfg = b"<ObjectLockConfiguration><ObjectLockEnabled>%s</ObjectLockEnabled></ObjectLockConfiguration>"
    resiste(st(como(RAIZ, "PUT", "/cofre?versioning", x)) == 409 and st(poe(RAIZ, "/cofre?object-lock", cfg % b"Disabled")) == 400 and st(como(RAIZ, "DELETE", "/cofre?object-lock")) == 501, "desligar a trava ou o versionamento, como administrador")
    resiste(all(st(poe(q, "/cofre?object-lock", cfg % b"Enabled")) == 403 for q in (ESCC, LERC, ESC)) and st(como(ESCC, "PUT", "/cofre-novo", b"", {"X-Amz-Bucket-Object-Lock-Enabled": "true"})) == 403, "mudar a trava do balde sem ser administrador")
    resiste(st(como(RAIZ, "DELETE", "/cofre")) == 409 and "vazio" in cli("balde", "remover", "cofre"), "remover o balde inteiro, como administrador")
    cam = [f"/cofre/{k}?{o}" for k in ("comp", "naoexiste") for o in ("retention", "legal-hold", f"retention&versionId={tv}")] + ["/cofre?object-lock", "/naoexiste/x?retention"]
    resiste(all(st(r) == 403 and b"COMPLIANCE" not in r for c in cam for r in (pedir("GET", c), como(ESC, "GET", c), pedir("PUT", c, None, HO("OFF")), poe(ESC, c, HO("OFF")))), "ver ou mudar travas sem alcançar o balde, exista ou não")
    resiste(all(st(poe(LERC, f"/cofre/{k}?{o}", y)) == 403 for k in TR for o, y in (("legal-hold", HO("OFF")), ("retention", RT("COMPLIANCE", F)))), "chave de leitura mudando travas")
    como(ESCC, "PUT", "/cofre/comp", b"por cima"); como(ESCC, "DELETE", "/cofre/comp"); como(ESCC, "PUT", "/cofre/comp?tagging", E([("a", "b")]))
    como(ESCC, "PUT", f"/cofre/comp?versionId={tv}", b"por cima"); como(ESCC, "PUT", f"/cofre/comp?tagging&versionId={tv}", E([("a", "b")])); como(ESCC, "PUT", "/cofre/comp", b"", {"X-Amz-Copy-Source": f"/cofre/comp?versionId={tv}", "X-Amz-Metadata-Directive": "REPLACE"})
    resiste(inteiros() and st(como(RAIZ, "DELETE", f"/cofre/comp?versionId={tv}", b"", FURA)) == 403, "sobrescrever, apagar, etiquetar e copiar por cima do travado")
    passou = [c for c in ({"X-Amz-Object-Lock-Mode": "COMPLIANCE"}, {"X-Amz-Object-Lock-Mode": "X", "X-Amz-Object-Lock-Retain-Until-Date": F}, {"X-Amz-Object-Lock-Legal-Hold": "SIM"}, {"X-Amz-Object-Lock-Mode": "COMPLIANCE", "X-Amz-Object-Lock-Retain-Until-Date": "ontem"}, {"X-Amz-Object-Lock-Legal-Hold": "ON"}) if st(como(ESCC, "PUT", "/cofre/ruim", b"x", c)) != 400]
    resiste(not passou and st(como(ESC, "PUT", "/fotos/ruim", b"x", {**md5(b"x"), "X-Amz-Object-Lock-Legal-Hold": "ON"})) == 400 and st(como(ESCC, "GET", "/cofre/ruim")) == 404, f"trava malfeita no envio não vira arquivo sem trava {passou[:2]}")
    LONGE = ("9999-12-31T23:59:59-23:59", time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 86400 * 36600)))
    s.put_object(Bucket="cofre", Key="longe", Body=b"x")
    passou = [d for d in LONGE if st(poe(ESCC, "/cofre/longe?retention", RT("COMPLIANCE", d))) != 400 or st(como(ESCC, "PUT", "/cofre/longe", b"y", {**md5(b"y"), "X-Amz-Object-Lock-Mode": "COMPLIANCE", "X-Amz-Object-Lock-Retain-Until-Date": d})) != 400]
    resiste(not passou and s.get_object(Bucket="cofre", Key="longe")["Body"].read() == b"x", f"retenção além de 100 anos, que o cliente nem consegue ler {passou}")
    up1 = s.create_multipart_upload(Bucket="cofre", Key="partes")["UploadId"]; et = s.upload_part(Bucket="cofre", Key="partes", UploadId=up1, PartNumber=1, Body=b"p")["ETag"]
    fimx = f"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et}</ETag></Part></CompleteMultipartUpload>".encode()
    passou = [(c, n) for n, cam, x in (("cofre", "/cofre/ruim", b"x"), ("comum", "/fotos/ruim", b"x"), ("fim", f"/cofre/partes?uploadId={up1}", fimx)) for c in ({"X-Amz-Object-Lock-Modo": "COMPLIANCE"}, {"X-Amz-Object-Lock-Legal-Hold": ""}, {"X-Amz-Object-Lock-Mode": ""}, {"X-Amz-Object-Lock-Legal-Hold": "ON"}) if not (n == "cofre" and c.get("X-Amz-Object-Lock-Legal-Hold") == "ON") and st(como(RAIZ, "POST" if n == "fim" else "PUT", cam, x, {**md5(x), **c})) not in (400, 501)]
    resiste(not passou and st(como(RAIZ, "GET", "/cofre/partes")) == 404 and st(como(RAIZ, "GET", "/fotos/ruim")) == 404, f"cabeçalho de trava desconhecido, vazio ou fora de hora {passou[:2]}")
    RG = lambda m: b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule>" + m + b"</Rule></ObjectLockConfiguration>"
    PD = b"<DefaultRetention><Mode>GOVERNANCE</Mode><Days>1</Days></DefaultRetention>"
    ruins = [("/cofre/longe?retention", x) for x in (RT("GOVERNANCE", F).replace(b"<Mode>", b"<Mode>COMPLIANCE</Mode><Mode>"), RT("GOVERNANCE", F).replace(b"<Mode>", b"<x:Mode xmlns:x='urn:x'>COMPLIANCE</x:Mode><Mode>"), RT("GOVERNANCE", F).replace(b"</Mode>", b"<b/></Mode>"), RT("GOVERNANCE", F) + b"lixo", RT("GOVERNANCE", F) * 2, RT("GOVERNANCE", F).replace(b"</Retention>", f"<RetainUntilDate>{F0}</RetainUntilDate></Retention>".encode()))]
    ruins += [("/cofre/longe?legal-hold", x) for x in (HO("ON").replace(b"</LegalHold>", b"<Status>OFF</Status></LegalHold>"), HO("ON") + HO("OFF"), HO("ON<b/>"))] + [("/cofre?object-lock", RG(x)) for x in (PD * 2, PD.replace(b"<Days>", b"<Days>9</Days><Days>"), PD.replace(b"</Mode>", b"</Mode><Mode>COMPLIANCE</Mode>"))]
    passou = [(c, x) for c, x in ruins if st(poe(RAIZ, c, x)) != 400]
    resiste(not passou and st(como(RAIZ, "GET", "/cofre/longe?retention")) == 404, f"XML de trava ambíguo {passou[:2]}")
    r = [st(como(ESCC, "PUT", "/cofre/ruim", b"x", {"X-Amz-Trailer": x, "X-Amz-Object-Lock-Legal-Hold": "ON"})) for x in ("x-amz-checksum-crc32", "x-amz-checksum-nada")]
    resiste(r == [400, 400] and st(como(ESCC, "GET", "/cofre/ruim")) == 404, f"envio com trava que só promete a soma {r}")
    dois, casos = [], []
    def disputa(i):
        nome = f"sai{i}"; s.create_bucket(Bucket=nome, ObjectLockEnabledForBucket=True); rs = {}
        def envia():
            time.sleep(5.98 + i % 8 * 0.008) # a remoção espera 6 s antes de conferir se o balde está vazio
            rs["p"] = st(como(RAIZ, "PUT", f"/{nome}/k", b"x", {**md5(b"x"), "X-Amz-Object-Lock-Mode": "COMPLIANCE", "X-Amz-Object-Lock-Retain-Until-Date": F0}))
        t = threading.Thread(target=envia); t.start(); rs["d"] = st(pedir("DELETE", f"/{nome}", assinar(*RAIZ, "DELETE", f"/{nome}"), espera=30)); t.join(); casos.append(rs)
        if rs == {"p": 200, "d": 204} or 0 in rs.values() or (rs["p"] == 200) != (st(como(RAIZ, "GET", f"/{nome}/k")) == 200): dois.append(rs)
    for lote in range(3):
        ts = [threading.Thread(target=disputa, args=(lote * 8 + i,)) for i in range(8)]; [t.start() for t in ts]; [t.join() for t in ts]
    dois += [] if len(casos) == 24 else ["rodada perdida"]
    print("   ", {str(x): casos.count(x) for x in casos})
    resiste(not dois, f"remover o balde enquanto chega um arquivo travado {dois[:3]}")
    fim = []
    def ataca(i):
        for j in range(15):
            como((ESCC, RAIZ)[i % 2], "DELETE", f"/cofre/comp?versionId={tv}", b"", FURA); poe(ESCC, f"/cofre/comp?retention&versionId={tv}", RT("COMPLIANCE", F0), FURA)
            como(ESCC, "PUT", f"/cofre/comp?tagging&versionId={tv}", E([("i", str(j))])); fim.append(st(poe(ESCC, f"/cofre/guarda?legal-hold&versionId={hv}", HO("ON"))))
    ts = [threading.Thread(target=ataca, args=(i,)) for i in range(6)]; [t.start() for t in ts]; [t.join() for t in ts]
    r = como(RAIZ, "GET", f"/cofre/comp?retention&versionId={tv}")
    resiste(inteiros() and F[:-1].encode() in r and b"COMPLIANCE" in r and 200 in fim, "90 rodadas de ataque simultâneo a uma retenção")

    print("\n== Injeção")
    c = "/fotos/a?response-content-disposition=" + up.quote("x\r\nSet-Cookie: roubo=1\r\n\r\n<script>")
    r = pedir("GET", link("GET", c))
    resiste(b"\r\nSet-Cookie" not in r and st(r) == 200, "quebra de linha em cabeçalho de resposta")
    como(ESC, "PUT", "/fotos/" + up.quote('x\n{"level":"FALSO"}'), b"")
    log.flush(); resiste(not re.search(r'^\{"level":"FALSO"', open(TMP + "/log").read(), re.M), "linha falsa nos registros")
    r = como(ESC, "GET", "/fotos/" + up.quote("<script>alert(1)</script>"))
    resiste(b"<script>" not in r, "script refletido na página de erro")
    for nome, x in {"XML bomba": ha + b"<Delete><Object><Key>&j;</Key></Object></Delete>", "XXE": b'<!DOCTYPE d [<!ENTITY x SYSTEM "file:///etc/passwd">]><Delete><Object><Key>&x;</Key></Object></Delete>', "XML com 500 mil níveis": b"<a>" * 500_000, "XML de 6 MB": b"<Delete>" + b" " * (6 << 20)}.items():
        r = como(ESC, "POST", "/fotos?delete", x)
        resiste(st(r) == 400 and b"root:" not in r, nome)

    print("\n== Contrabando de pedidos e HTTP malformado")
    contra = "GET /docs/segredo HTTP/1.1\r\nHost: x\r\n\r\n"
    r = bruto(f"POST /fotos HTTP/1.1\r\nHost: x\r\nContent-Length: {len(contra)+5}\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n{contra}", espera=2)
    resiste(r.count(b"HTTP/1.1 ") <= 1 or b"Connection: close" in r.split(b"\r\n\r\n")[0], "Content-Length junto com Transfer-Encoding")
    resiste(st(bruto(f"POST /fotos HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nContent-Length: 9\r\n\r\nx", espera=2)) == 400, "Content-Length duplicado")
    resiste(st(bruto("GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n", espera=2)) == 400, "Host duplicado")
    resiste(st(bruto(b"GET / HTTP/1.1\r\nHost: a\r\nX: " + b"a" * 200_000 + b"\r\n\r\n", espera=2)) in (0, 431), "cabeçalho de 200 KB")
    for t in ("7fffffffffffffff", "ffffffffffffffffff", "-1", "0x10", ""):
        cab = {"X-Amz-Content-Sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER", "X-Amz-Decoded-Content-Length": "5", "X-Amz-Trailer": "x-amz-checksum-crc32"}
        req = AWSRequest("PUT", f"http://127.0.0.1:{P}/fotos/ch", data=b"", headers=cab)
        class A(S3SigV4Auth):
            def payload(self, r): return cab["X-Amz-Content-Sha256"]
            def _modify_request_before_signing(self, r): super()._modify_request_before_signing(r); r.headers.replace_header("X-Amz-Content-SHA256", cab["X-Amz-Content-Sha256"])
        A(Credentials(*ESC), "s3", "us-east-1").add_auth(req)
        if st(pedir("PUT", "/fotos/ch", dict(req.headers.items()), f"{t}\r\nabcde\r\n0\r\n\r\n".encode(), espera=3)) != 400: resiste(False, f"bloco com tamanho {t!r}")
    resiste(True, "blocos com tamanhos absurdos")
    rnd, m0, base = random.Random(7), rss(), pedir("GET", "/fotos/a?x=1", assinar(*ESC, "GET", "/fotos/a?x=1"))
    modelo = b"PUT /fotos/z?partNumber=1&uploadId=x HTTP/1.1\r\nHost: a\r\n" + "".join(f"{k}: {v}\r\n" for k, v in assinar(*ESC, "PUT", "/fotos/z", b"abc").items()).encode() + b"Range: bytes=0-5\r\nContent-Length: 3\r\n\r\nabc"
    ruins = 0
    for _ in range(3000):
        b = bytearray(modelo)
        for _ in range(rnd.randint(1, 6)):
            i = rnd.randrange(len(b)); b[i:i + rnd.randint(0, 3)] = bytes(rnd.randrange(256) for _ in range(rnd.randint(0, 3)))
        k = socket.create_connection(("127.0.0.1", P)); k.settimeout(3)
        try:
            k.sendall(b); k.shutdown(socket.SHUT_WR); r = k.recv(300)
            ruins += st(r) in (200, 500)
        except OSError: pass
        k.close()
    resiste(ruins == 0 and vivo(), "3.000 pedidos corrompidos ao acaso")

    print("\n== Negação de serviço, sem nenhuma credencial")
    def presas(dados, qtd, segundos):
        ks = []
        for _ in range(qtd):
            k = socket.create_connection(("127.0.0.1", P)); k.sendall(dados); k.settimeout(0.01); ks.append(k)
        time.sleep(1); ok1 = vivo(); time.sleep(segundos)
        abertas = 0
        for k in ks:
            try:
                while k.recv(65536): pass
            except socket.timeout: abertas += 1
            except OSError: pass
            k.close()
        return ok1, abertas
    ok1, ab = presas(b"GET / HTTP/1.1\r\nHost: a\r\nX-", 300, 17)
    resiste(ok1 and ab == 0, f"300 conexões com cabeçalho pela metade ({ab} ainda presas após 18 s)")
    ok1, ab = presas(b"PUT /fotos/a HTTP/1.1\r\nHost: a\r\nContent-Length: 1000\r\n\r\nx", 300, 17)
    resiste(ok1 and ab == 0, f"300 envios anônimos que nunca terminam ({ab} ainda presas após 18 s)")
    ks = []
    for _ in range(60):
        k = socket.socket(); k.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096); k.connect(("127.0.0.1", P)); k.sendall(b"GET /publico/grande HTTP/1.1\r\nHost: a\r\n\r\n"); ks.append(k)
    time.sleep(2)
    resiste(vivo(), "60 downloads públicos travados de propósito não param o serviço")
    for k in ks: k.close()
    time.sleep(1)
    resiste(rss() < 250, f"memória sob ataque ({rss()} MB)")

    print("\n== Porta interna do cluster")
    seg = hmac.new(bytes.fromhex(MESTRA), b"paiol/v1/interno", hashlib.sha256).digest()
    def interno(metodo, uri, corpo=b"", ts=None, sha=None, chave=seg, **t):
        ts = str(ts or int(time.time())); sha = sha or hashlib.sha256(corpo).hexdigest()
        a = hmac.new(chave, f"{metodo}\n{uri}\n{ts}\n{sha}".encode(), hashlib.sha256).hexdigest()
        return pedir(metodo, uri, {"X-Paiol-Hora": ts, "X-Paiol-Corpo": sha, "X-Paiol-Assinatura": a}, t.get("troca", corpo), porta=PI)
    resiste(st(pedir("GET", "/i/estado", porta=PI)) == 403 and st(interno("GET", "/i/estado", chave=b"x" * 32)) == 403, "sem assinatura ou com chave errada")
    resiste(st(interno("GET", "/i/estado")) == 200 and st(interno("GET", "/i/estado", ts=time.time() - 400 // 1)) in (400, 403), "pedido interno antigo")
    m = json.dumps({"b": "fotos", "k": "x", "v": "9"}).encode()
    resiste(st(interno("POST", "/i/confirmar", m, troca=m.replace(b"fotos", b"_chav"))) >= 400, "registro adulterado no caminho")
    for i in ("../../../../etc/passwd", "..%2f..%2findice.db", "a" * 31 + "/", "A" * 32):
        if st(interno("GET", "/i/blob/" + i)) == 200: resiste(False, "leitura de arquivo do sistema: " + i)
    resiste(True, "ler arquivos do sistema por ID de conteúdo")
    for porta in (PI, PI2):
        k = f"cofre\0comp\0{tv}"; sq = ~int(tv[:16], 16) & (1 << 64) - 1
        morta = json.dumps({"b": "_versoes", "k": k, "v": "99999999999999999999-aa", "vid": tv, "seq": sq, "del": True, "mod": 1}).encode()
        sha = hashlib.sha256(morta).hexdigest(); ts = str(int(time.time())); a = hmac.new(seg, f"POST\n/i/confirmar\n{ts}\n{sha}".encode(), hashlib.sha256).hexdigest()
        r = pedir("POST", "/i/confirmar", {"X-Paiol-Hora": ts, "X-Paiol-Corpo": sha, "X-Paiol-Assinatura": a}, morta, porta=porta)
        if st(r) == 200 and not inteiros(): resiste(False, "exclusão de servidor desatualizado")
    resiste(inteiros(), "servidor desatualizado mandando apagar um travado")
    r = interno("GET", "/i/estado")
    resiste(b"X-Paiol-Assinatura" in r, "respostas entre servidores também são assinadas")

    print("\n== Corridas")
    s.put_object(Bucket="fotos", Key="r", Body=b"0" * 300_000); erros = []; fim = time.time() + 5
    def grava(i):
        while time.time() < fim: s.put_object(Bucket="fotos", Key="r", Body=str(i).encode() * 300_000)
    def le():
        while time.time() < fim:
            try:
                b = s.get_object(Bucket="fotos", Key="r")["Body"].read()
                if len(b) != 300_000 or len(set(b)) != 1: erros.append("misturado")
            except Exception as e: erros.append(str(e)[:80])
    ts = [threading.Thread(target=grava, args=(i,)) for i in range(3)] + [threading.Thread(target=le) for _ in range(4)]
    [t.start() for t in ts]; [t.join() for t in ts]
    resiste(not erros, f"leitura nunca mistura versões {erros[:2]}")

    print("\n== Conexão reaproveitada depois de ociosa")
    k = socket.create_connection(("127.0.0.1", P)); k.settimeout(10)
    def um(c):
        k.sendall(f"GET {c} HTTP/1.1\r\nHost: a\r\n\r\n".encode()); r = b""
        while b"\r\n\r\n" not in r:
            b = k.recv(65536)
            if not b: return r
            r += b
        t = int(re.search(rb"Content-Length: (\d+)", r)[1]) + r.index(b"\r\n\r\n") + 4
        while len(r) < t: r += k.recv(1 << 20)
        return r
    um("/publico/grande"); time.sleep(65)
    try: r = um("/fotos/a")
    except OSError: r = b""
    resiste(st(r) == 403, "segundo pedido após 65 s parado")

    log.flush(); t = open(TMP + "/log").read()
    resiste("falha inesperada" not in t and "DATA RACE" not in t and all(p.poll() is None for p in procs), "nenhuma queda ou corrida de memória")
    resiste(SEG not in t and ESC[1] not in t and "X-Amz-Signature=" not in t, "registros sem segredos")
    print(f"\n{n - len(falhas)} de {n} ataques barrados"); [print("  FALHOU:", f) for f in falhas]
finally:
    for p in procs: p.kill()
    shutil.rmtree(TMP, ignore_errors=True)
sys.exit(bool(falhas))
