# Paiol

Armazenamento de arquivos para o seu próprio servidor, compatível com a API do Amazon S3. Funciona com os programas e bibliotecas que já falam S3: basta trocar o endereço. Paiol é o depósito onde se guarda a colheita.

> **Versão 0.2.** Passa nos testes deste repositório, mas ainda não tem histórico de uso real. Mantenha um backup separado.

## Instalar em um servidor

Você precisa de Docker e, para acesso pela internet, de um domínio apontando para o servidor com as portas 80 e 443 abertas.

```sh
sudo ./instalar.sh
```

O instalador mostra os discos do servidor (SSD ou HD), pergunta onde guardar os arquivos, se você quer o [Porão](#porão-arquivos-parados-em-um-disco-mais-barato) e qual é o domínio. Ele nunca formata nem apaga disco. Rode de novo quando quiser mudar uma escolha: senhas e dados são mantidos.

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

## Porão: arquivos parados em um disco mais barato

Opcional e desligado de fábrica. Precisa de um segundo disco, de preferência um HD.

```sh
docker compose exec paiol /paiol balde porao fotos 90        # desce após 90 dias sem ser baixado
docker compose exec paiol /paiol balde porao backups sempre  # o balde inteiro mora no HD
docker compose exec paiol /paiol balde porao fotos desligado # para de descer
docker compose exec paiol /paiol porao                       # situação
```

O que muda para quem usa o balde:

- **Endereço, nome, listagem e links:** nada. O balde não fica bloqueado nem fora do ar em nenhum momento da mudança.
- **Baixar algo que está no HD:** funciona na hora, na velocidade do HD. Quando o download termina, o arquivo volta para o SSD (menos em baldes `sempre`).
- **Durante a mudança:** ela roda de madrugada (3h), copia aos poucos e recua quando há gente usando. O original só é apagado depois que a cópia é relida e conferida.
- **Enviar:** o arquivo novo sempre chega ao SSD, e desce depois.

Bom saber:

- Só baixar ou copiar conta como uso; listar e consultar, não. A contagem começa na instalação da versão 0.2.
- Arquivos com menos de 128 KB ficam no SSD: ocupam pouco e são os que mais sofrem no HD.
- Um backup que baixa tudo conta como uso e traz os arquivos de volta. Prefira ferramentas que só copiam o que mudou.
- Desligar a opção não traz de volta o que já desceu: volta quando for baixado, ou tudo de uma vez com `porao esvaziar`.
- Se o SSD encher, os envios novos vão direto para o HD em vez de falhar.
- Se o HD não estiver montado, o Paiol se recusa a iniciar, para não parecer que os arquivos sumiram.
- Em cluster, cada servidor cuida dos próprios discos e conta só os downloads que ele mesmo entregou.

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

Versionamento, regras de expiração (e a API de Lifecycle do S3; o Porão é configurado pela linha de comando), trava de objetos, etiquetas, políticas em JSON, ACL por arquivo, KMS, envio por formulário HTML e painel web. Pedidos desses recursos recebem erro claro (`NotImplemented`), em vez de serem ignorados. Gravação condicional (`If-None-Match`) funciona só com um servidor.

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
| `PAIOL_PORAO` | | pasta do segundo disco |
| `PAIOL_PORAO_DIAS` | `0` | dias sem uso para descer, em todos os baldes; 0 é desligado |
| `PAIOL_PORAO_HORA` | `3` | hora da descida, no fuso de `TZ` |
| `PAIOL_PORAO_MIN_KB` | `128` | arquivos menores não descem |
| `PAIOL_REPARO_SEGUNDOS` | `600` | intervalo do reparo |

Qualquer uma aceita o sufixo `_ARQUIVO` para ler o valor de um arquivo (segredos do Docker).

## Desenvolver

```sh
go test ./... && go build -o paiol .
pip install boto3 && python3 testes/testar.py ./paiol   # funcionamento
python3 testes/invadir.py ./paiol                       # ataques
sudo python3 testes/porao.py ./paiol                    # Porão, com dois discos
sudo python3 testes/carga.py ./paiol                    # mede o impacto nos usuários
```

`s3.go` traz a API; `auth.go`, as assinaturas; `cluster.go`, a replicação; `armazem.go`, o disco; `porao.go`, o Porão; `cripto.go`, a cifra. Dependências em `terceiros/`: [bbolt](https://github.com/etcd-io/bbolt) (MIT) e golang.org/x/sys (BSD).
