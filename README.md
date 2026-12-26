# Paiol

Armazenamento de arquivos para o seu próprio servidor, compatível com a API do Amazon S3. Funciona com os programas e bibliotecas que já falam S3: basta trocar o endereço. Paiol é o depósito onde se guarda a colheita.

> **Versão 0.1.** Passa nos testes deste repositório, mas ainda não tem histórico de uso real. Mantenha um backup separado.

## Instalar em um servidor

Você precisa de Docker e de um domínio apontando para o servidor, com as portas 80 e 443 abertas.

```sh
docker build -t paiol .
docker run --rm paiol gerar-config > .env
echo "DOMINIO=arquivos.exemplo.com.br" >> .env
chmod 600 .env
docker compose up -d
docker compose exec paiol /paiol estado
```

**Guarde uma cópia do `.env` fora do servidor.** Sem a `PAIOL_CHAVE_MESTRA`, ninguém recupera os arquivos.

## Usar

Crie um balde (o "bucket" do S3) e uma chave só para a sua aplicação. Não use a chave de administrador do `.env` nos seus sistemas.

```sh
docker compose exec paiol /paiol balde criar fotos
docker compose exec paiol /paiol chave criar --nome meu-site --baldes fotos --nivel escrita
```

Python:

```python
import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="https://arquivos.exemplo.com.br",
    aws_access_key_id="PAIOL...",
    aws_secret_access_key="...",
    region_name="us-east-1",
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
)
s3.upload_file("gato.jpg", "fotos", "gato.jpg")
link = s3.generate_presigned_url("get_object", Params={"Bucket": "fotos", "Key": "gato.jpg"}, ExpiresIn=3600)
```

JavaScript:

```js
import { S3Client } from "@aws-sdk/client-s3";
const s3 = new S3Client({
  endpoint: "https://arquivos.exemplo.com.br",
  region: "us-east-1",
  forcePathStyle: true,
  credentials: { accessKeyId: "PAIOL...", secretAccessKey: "..." },
});
```

AWS CLI:

```sh
aws --endpoint-url https://arquivos.exemplo.com.br s3 cp gato.jpg s3://fotos/
```

`paiol ajuda` lista os outros comandos, como remover chaves e tornar um balde público.

## Crescer para vários servidores

Com 3 ou mais servidores, cada arquivo fica em 3 deles. Um pode cair sem parar leituras nem gravações, e ao voltar recebe sozinho o que perdeu.

1. Ligue os servidores por rede privada ou VPN (WireGuard, por exemplo).
2. Em cada um, use `implantar/cluster/docker-compose.yml` e preencha o `.env` como explicado no topo do arquivo.
3. Distribua o acesso com um balanceador de carga na frente. Qualquer servidor atende qualquer pedido; `/_paiol/saude` responde 200 quando está tudo bem.

**Mais servidores depois:** acrescente o endereço em `PAIOL_SERVIDORES` em todos e reinicie todos juntos. Os arquivos se redistribuem sozinhos. Faça isso com todos no ar e um de cada vez.

**De um servidor para cluster:** o servidor original mantém a pasta de dados e as mesmas chaves; os novos começam vazios.

**Retirar um servidor:** tire o endereço da lista nos que ficam e reinicie-os. Retire um por vez e espere o reparo terminar (acompanhe `reparo` nos registros) antes do próximo.

| Servidores | Cópias | Pode cair | Espaço útil |
|---|---|---|---|
| 1 | 1 | nenhum | 100% |
| 2 | 2 | lê com 1 fora, mas não grava | 50% |
| 3 | 3 | 1 | 33% |
| 6 | 3 | 1 com garantia | 33% |

Um servidor fora do ar por 9 dias ou mais se recusa a voltar com os dados antigos, para não ressuscitar arquivos apagados. Esvazie a pasta de dados dele e inicie de novo.

## Segurança

- Todo conteúdo é cifrado no disco com AES-256-GCM, com uma chave por arquivo. Alteração ou dano é detectado na leitura; em cluster, outra cópia assume.
- Pedidos exigem assinatura AWS V4. Cada chave alcança só os baldes indicados, para ler ou gravar.
- Baldes nascem privados. Balde público permite baixar arquivos pelo link, nunca listar ou gravar.
- **Nomes de arquivos, tamanhos e metadados não são cifrados no disco.** Não ponha dados pessoais em nomes de arquivos.
- A porta 9001 (conversa entre servidores) exige assinatura, mas deve ficar só na rede privada. O Docker publica portas por fora do `ufw`: confira o `IP_PRIVADO`.
- Os comandos de administração só funcionam de dentro do servidor, mesmo com a senha certa.
- Balde público ocupa no máximo metade dos pedidos simultâneos. O Paiol não limita acessos por IP: contra ataques de volume, ponha uma CDN ou um firewall na frente.
- Arquivos HTML em balde público abrem no navegador como página do seu domínio. Use um domínio só para o Paiol, separado do seu sistema.
- Não há cota por chave: quem pode gravar pode encher o disco (até o limite de `PAIOL_MIN_LIVRE_MB`).
- A conversa entre servidores é assinada nos dois sentidos, mas nomes de arquivos trafegam legíveis se a rede não for cifrada. Prefira WireGuard.
- O contêiner roda sem root e com o sistema de arquivos somente leitura.

## Backup

Replicação não é backup: um arquivo apagado some de todas as cópias. Copie para outro lugar com `rclone sync` ou `aws s3 sync`, usando uma chave de leitura. Uma cópia crua da pasta de dados só é confiável com o Paiol parado.

## O que não tem

Versionamento, regras de expiração, trava de objetos, etiquetas, políticas em JSON, ACL por arquivo, KMS, envio por formulário HTML e painel web. Pedidos desses recursos recebem erro claro (`NotImplemented`), em vez de serem ignorados. Gravação condicional (`If-None-Match`) funciona só com um servidor.

## Configuração

| Variável | Padrão | Para quê |
|---|---|---|
| `PAIOL_ACESSO`, `PAIOL_SEGREDO` | obrigatórias | credencial de administrador |
| `PAIOL_CHAVE_MESTRA` | obrigatória | cifra os dados; nunca pode mudar |
| `PAIOL_DADOS` | `/dados` | pasta de dados |
| `PAIOL_PORTA` | `:9000` | porta da API |
| `PAIOL_REGIAO` | `us-east-1` | região informada aos clientes |
| `PAIOL_DOMINIO` | | aceita também `balde.dominio` |
| `PAIOL_TLS_CERT`, `PAIOL_TLS_CHAVE` | | HTTPS direto, sem Caddy |
| `PAIOL_MIN_LIVRE_MB` | `1024` | recusa gravações abaixo deste espaço livre |
| `PAIOL_MAX_PEDIDOS` | `1000` | pedidos simultâneos |
| `PAIOL_SERVIDORES`, `PAIOL_ESTE_SERVIDOR` | | endereços do cluster |
| `PAIOL_COPIAS` | até 3 | cópias de cada arquivo |
| `PAIOL_PORTA_INTERNA` | `:9001` | porta entre servidores |
| `PAIOL_ADMIN_REMOTO` | | `sim` permite usar os comandos de administração de outra máquina |
| `PAIOL_REPARO_SEGUNDOS` | `600` | intervalo do reparo |

Qualquer uma aceita o sufixo `_ARQUIVO` para ler o valor de um arquivo (segredos do Docker).

## Desenvolver

```sh
go test ./... && go build -o paiol .
pip install boto3 && python3 testes/testar.py ./paiol   # funcionamento
python3 testes/invadir.py ./paiol                       # ataques
```

`s3.go` traz a API; `auth.go`, as assinaturas; `cluster.go`, a replicação; `armazem.go`, o disco; `cripto.go`, a cifra. Dependências em `terceiros/`: [bbolt](https://github.com/etcd-io/bbolt) (MIT) e golang.org/x/sys (BSD).
