<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="marca/logo-escuro.svg">
    <img src="marca/logo.svg" alt="Paiol" height="96">
  </picture>
</p>

# Paiol

Armazenamento de arquivos para o seu próprio servidor, compatível com a API do Amazon S3. Funciona com os programas e bibliotecas que já falam S3: basta trocar o endereço. Paiol é o depósito onde se guarda a colheita.

> **Versão 0.2.** Passa nos testes deste repositório, mas ainda não tem histórico de uso real. Mantenha um backup separado.

**Neste guia:** [O que ele faz](#o-que-ele-faz) · [Instalar](#instalar-em-um-servidor) · [Usar](#usar) · [Comandos](#comandos) · [Versões](#versões-desfazer-uma-troca-ou-exclusão) · [Etiquetas](#etiquetas-organizar-arquivos-e-baldes) · [Trava](#trava-impedir-que-um-arquivo-seja-apagado) · [Porão](#porão-arquivos-parados-em-um-disco-mais-barato) · [Vários servidores](#crescer-para-vários-servidores) · [Segurança](#segurança) · [Backup](#backup) · [Atualizar](#atualizar) · [Resolver problemas](#resolver-problemas) · [Desinstalar](#desinstalar) · [Configuração](#configuração)

## O que ele faz

| Recurso | Como funciona |
|---|---|
| API do S3 | enviar, baixar (inteiro ou em parte), copiar, listar, apagar um ou vários |
| Arquivos grandes | envio em partes, até 5 TB por arquivo |
| Links temporários | para baixar ou enviar sem expor a chave, com validade de até 7 dias |
| Chaves de acesso | uma por aplicação, limitada aos baldes dela, para ler ou gravar |
| Baldes públicos | opcional; qualquer um com o link baixa, ninguém lista nem grava |
| Envio direto do navegador | regras de CORS por balde |
| Criptografia | todo conteúdo cifrado no disco (AES-256-GCM) |
| Conferência | MD5, SHA e CRC no envio; dano no disco é detectado na leitura e numa vistoria semanal |
| Versões | guarda o que foi sobrescrito ou apagado, para poder voltar atrás (opcional, por balde) |
| Etiquetas | pares como `projeto=site` em arquivos e baldes, para organizar |
| Trava | impede apagar ou trocar um arquivo até uma data (opcional, por balde) |
| Porão | arquivos parados descem para o HD e voltam ao SSD quando usados (opcional) |
| Cluster | 3 cópias de cada arquivo, conserto automático quando um servidor volta |
| HTTPS | certificado automático com Caddy |
| Instalador | detecta SSD e HD e faz as perguntas |

O que ainda não existe está em [O que não tem](#o-que-não-tem).

## Instalar em um servidor

Você precisa de:

- Linux com [Docker](https://docs.docker.com/engine/install/) e o plugin Docker Compose;
- para acesso pela internet, um domínio apontando para o servidor e as portas 80 e 443 abertas.

```sh
git clone https://github.com/rairangelos/paiol.git
cd paiol
sudo ./instalar.sh
```

No fim, confira se está tudo no ar:

```sh
sudo docker compose exec paiol /paiol estado
```

O instalador mostra os discos do servidor (SSD ou HD), pergunta onde guardar os arquivos, se você quer o [Porão](#porão-arquivos-parados-em-um-disco-mais-barato) e qual é o domínio. Ele nunca formata nem apaga disco. Rode de novo quando quiser mudar uma escolha: senhas e dados são mantidos.

Sem domínio, o Paiol atende só dentro do próprio servidor, em `http://127.0.0.1:9000`. Serve para aplicações que rodam nele, ou para pôr atrás de um proxy que você já tenha. O proxy precisa repassar o cabeçalho `Host` original.

Sem Docker: compile com `go build -o /usr/local/bin/paiol .` e use `implantar/paiol.service` (systemd).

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

Para o navegador enviar direto ao Paiol, gere um link de envio no seu sistema (`generate_presigned_url("put_object", ...)`) e libere a origem do site, com a chave de administrador:

```sh
aws --endpoint-url https://arquivos.exemplo.com.br s3api put-bucket-cors --bucket fotos --cors-configuration \
  '{"CORSRules":[{"AllowedOrigins":["https://meusite.com.br"],"AllowedMethods":["PUT","GET"],"AllowedHeaders":["*"]}]}'
```

## Comandos

Rode na pasta do Paiol. Este atalho encurta tudo (ponha no `~/.bashrc` para ficar permanente):

```sh
alias paiol='sudo docker compose --project-directory ~/paiol exec paiol /paiol'   # troque ~/paiol pela sua pasta
```

| Comando | O que faz |
|---|---|
| `paiol estado` | servidores no ar, espaço em disco, arquivos sem cópia boa e, em cluster, se a mudança de servidores terminou |
| `paiol balde criar NOME` | cria um balde |
| `paiol balde listar` | mostra os baldes e quais são públicos |
| `paiol balde publico NOME` | qualquer um com o link pode baixar |
| `paiol balde privado NOME` | volta a exigir chave ou link temporário |
| `paiol balde remover NOME` | remove, só se estiver vazio |
| `paiol chave criar --nome APP --baldes fotos,site-* --nivel escrita` | cria uma chave; `leitura` só baixa e lista, `escrita` também envia e apaga |
| `paiol chave listar` | mostra as chaves, sem os segredos |
| `paiol chave remover ID` | corta o acesso em até 5 segundos |
| `paiol porao` | situação do Porão |
| `paiol balde porao NOME 90` | desce o que passar 90 dias sem uso; aceita também `sempre`, `desligado` e `padrao` |
| `paiol porao agora` | faz a descida já, sem esperar a madrugada |
| `paiol porao esvaziar` | traz tudo de volta ao SSD, para retirar o HD |
| `paiol ajuda` | lista os comandos |

## Versões: desfazer uma troca ou exclusão

Opcional, por balde, e desligado de fábrica. Com o versionamento ligado, sobrescrever um arquivo guarda o anterior, e apagar só o esconde. Ligue com a chave de administrador:

```sh
alias s3api='aws --endpoint-url https://arquivos.exemplo.com.br s3api'
s3api put-bucket-versioning --bucket fotos --versioning-configuration Status=Enabled
```

| Para | Comando |
|---|---|
| ver as versões | `s3api list-object-versions --bucket fotos --prefix gato.jpg` |
| baixar uma versão antiga | `s3api get-object --bucket fotos --key gato.jpg --version-id ID gato.jpg` |
| voltar a uma versão antiga | `s3api copy-object --bucket fotos --key gato.jpg --copy-source "fotos/gato.jpg?versionId=ID"` |
| recuperar um arquivo apagado | `s3api delete-object --bucket fotos --key gato.jpg --version-id ID`, com o ID do marcador de exclusão (`DeleteMarkers` na lista) |
| apagar uma versão de vez | o mesmo comando, com o ID da versão |
| parar de guardar versões novas | `s3api put-bucket-versioning --bucket fotos --versioning-configuration Status=Suspended` |

Bom saber:

- **Cada versão ocupa o espaço de um arquivo inteiro.** Nada é apagado sozinho: remova as versões que não quiser mais.
- O que já estava no balde não se perde: vira a versão `null`.
- Depois de ligado, dá para suspender, mas não para desligar. Suspenso, as versões guardadas ficam, e as gravações novas trocam só a versão `null`.
- Uma chave de `escrita` também pode apagar versões de vez. O versionamento protege de enganos, não de uma chave roubada: mantenha o [backup](#backup).
- Um balde só pode ser removido depois de apagadas todas as versões e marcadores.
- Em cluster, ligar exige todos os servidores no ar e atualizados, e leva alguns segundos.
- **Não volte para uma versão anterior do Paiol depois de ligar:** ela não entende as versões e pode apagar arquivos.
- Exclusão com segundo fator (`MfaDelete`) não existe aqui e é recusada.

## Etiquetas: organizar arquivos e baldes

Etiquetas são pares de chave e valor, como `projeto=site`. Dá para pôr, trocar e tirar a qualquer momento, sem reenviar o arquivo. Nos exemplos, `s3api` é o atalho da seção anterior.

| Para | Comando |
|---|---|
| pôr ou trocar | `s3api put-object-tagging --bucket fotos --key gato.jpg --tagging 'TagSet=[{Key=projeto,Value=site}]'` |
| ver | `s3api get-object-tagging --bucket fotos --key gato.jpg` |
| tirar todas | `s3api delete-object-tagging --bucket fotos --key gato.jpg` |
| enviar já com etiquetas | `s3api put-object --bucket fotos --key gato.jpg --body gato.jpg --tagging 'projeto=site&ano=2026'` |
| etiquetar o balde | `s3api put-bucket-tagging --bucket fotos --tagging 'TagSet=[{Key=setor,Value=vendas}]'` |

Bom saber:

- Pôr etiquetas troca a lista inteira: envie também as que quer manter.
- São até 10 por arquivo e 50 por balde. A chave tem até 128 caracteres e o valor, até 256: letras, números, espaços e `+ - = . _ : / @`. Chaves que começam com `aws:` são recusadas.
- A data e o conteúdo do arquivo não mudam, nem é criada uma versão nova. Com o [versionamento](#versões-desfazer-uma-troca-ou-exclusão) ligado, cada versão tem as próprias etiquetas (`--version-id ID`), e enviar o arquivo de novo começa sem nenhuma.
- Copiar leva as etiquetas junto. Para trocá-las na cópia, use `--tagging-directive REPLACE`: sem ele, como no S3, as etiquetas do pedido são ignoradas e valem as da origem.
- Uma chave de `leitura` vê as etiquetas; uma de `escrita` também muda as dos arquivos. As do balde, só o administrador muda. Em balde público, quem baixa sem chave não as vê.
- **Em cluster, só use etiquetas depois de atualizar todos os servidores.** Um servidor com versão antiga do Paiol guarda o arquivo, mas perde as etiquetas sem avisar. Se isso acontecer, atualize-o e ponha as etiquetas de novo.

## Trava: impedir que um arquivo seja apagado

Opcional, por balde. Um arquivo com prazo não pode ser apagado de vez nem trocado até o prazo vencer, mesmo por quem tem chave de escrita. Serve para notas fiscais, contratos e backups. É a trava de objetos do S3 (Object Lock). Ligue com a chave de administrador; o [versionamento](#versões-desfazer-uma-troca-ou-exclusão) precisa estar ligado antes:

```sh
s3api put-object-lock-configuration --bucket fotos --object-lock-configuration ObjectLockEnabled=Enabled
```

São três tipos:

| Tipo | Quem tira antes da hora |
|---|---|
| `GOVERNANCE` (com prazo) | só o administrador, pedindo isso no comando |
| `COMPLIANCE` (com prazo) | **ninguém, nem o administrador** |
| guarda legal (sem prazo) | qualquer chave de escrita, desligando-a |

A guarda legal evita enganos, mas **não protege contra uma chave de escrita roubada**: quem a tiver pode desligar a guarda e apagar. Contra isso, use `GOVERNANCE` ou `COMPLIANCE`.

> **`COMPLIANCE` não tem volta.** Um prazo de 10 anos posto por engano ocupa o disco por 10 anos: só dá para aumentar. Teste antes com `GOVERNANCE` e prazos curtos.

| Para | Comando |
|---|---|
| travar por 30 dias tudo o que chegar sem prazo próprio | `s3api put-object-lock-configuration --bucket fotos --object-lock-configuration 'ObjectLockEnabled=Enabled,Rule={DefaultRetention={Mode=GOVERNANCE,Days=30}}'` |
| travar um arquivo, ou aumentar o prazo | `s3api put-object-retention --bucket fotos --key gato.jpg --retention 'Mode=GOVERNANCE,RetainUntilDate=2030-12-31T00:00:00Z'` |
| ver o prazo | `s3api get-object-retention --bucket fotos --key gato.jpg` |
| ligar a guarda legal | `s3api put-object-legal-hold --bucket fotos --key gato.jpg --legal-hold Status=ON` (`OFF` desliga) |
| apagar antes da hora (`GOVERNANCE`, administrador) | `s3api delete-object --bucket fotos --key gato.jpg --version-id ID --bypass-governance-retention` |

Bom saber:

- **A trava vale dentro do Paiol.** Quem tem acesso ao servidor ou ao disco ainda pode apagar os arquivos por fora. Mantenha o [backup](#backup).
- A trava vale para cada versão. Apagar sem dizer a versão continua funcionando: só esconde o arquivo, e a versão travada fica guardada.
- Depois de ligada, a trava do balde não desliga, e o versionamento não pode mais ser suspenso. O prazo padrão pode ser trocado ou retirado, e só afeta o que chegar depois.
- O prazo padrão não é um mínimo: quem envia pode escolher outro, até menor. O máximo é 100 anos.
- O que já estava no balde não é travado sozinho, e uma cópia não herda a trava da origem.
- Uma chave de `escrita` pode travar arquivos, aumentar prazos e ligar ou desligar a guarda legal. Com chave roubada, isso serve para encher o disco com arquivos que não saem: cuide dela.
- Um balde com versões travadas não pode ser removido.
- Se apagar antes da hora responder erro 503, repita o comando: o arquivo pode continuar legível, mas já sem a proteção da trava.
- Um envio que chega bem na hora em que o balde é removido recebe erro 404, mas o arquivo pode ter ficado guardado: ele reaparece se você criar outro balde com o mesmo nome. Se ficou com `COMPLIANCE`, o balde novo só pode ser removido quando o prazo vencer.
- Em cluster, travar, destravar e apagar versões de vez exige todos os servidores no ar enquanto os arquivos mudam de lugar, depois de acrescentar ou retirar servidores. Se faltar algum, a resposta é erro 503, e nada é apagado.
- **O prazo segue o relógio do servidor.** Mantenha o NTP ligado: com um servidor só, quem adianta o relógio vence a trava. Em cluster, vale o relógio mais atrasado entre os servidores no ar.
- Ao enviar um arquivo já com trava, o cliente precisa mandar `Content-MD5` ou `x-amz-checksum-*`. A AWS CLI e o boto3 atuais já fazem isso.
- Em cluster, ligar exige todos os servidores no ar e atualizados, e leva alguns segundos. Travar um arquivo de antes do versionamento (versão `null`) exige no ar todos os servidores que o guardam.
- **Não use uma versão anterior do Paiol depois de ligar.** Num servidor só, ela ignora a trava e apaga. Em cluster, se um servidor antigo entrar, os atualizados recusam as exclusões dele enquanto forem maioria, mas o que for enviado por ele fica sem o prazo padrão, e uma mudança na configuração do balde feita por ele desliga a trava para os envios novos. Atualize-o e ligue de novo.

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

**Mais servidores depois:** acrescente **um servidor por mudança**. Com todos no ar, ponha o endereço dele em `PAIOL_SERVIDORES` em todos, inclusive no novo, e reinicie todos juntos: a lista precisa ser a mesma em todos. Os arquivos se redistribuem sozinhos. Para acrescentar outro, espere `paiol estado` mostrar `Mudança de servidores: terminada`.

**De um servidor para cluster:** o servidor original mantém a pasta de dados e as mesmas chaves; os novos começam vazios. Mantenha o original no ar até `paiol estado` mostrar `Mudança de servidores: terminada`: até lá, só ele tem os arquivos antigos.

**Enquanto a mudança não termina:** depois de criar o cluster, acrescentar, retirar ou esvaziar um servidor, `paiol estado` mostra `Mudança de servidores: em andamento`. Com todos no ar, tudo funciona. Se um cair, ler e gravar arquivos continua funcionando, mas respondem erro 503, em vez de uma resposta incompleta ou errada: listar; criar, remover ou configurar um balde; e o que depende de saber que um arquivo não existe, como baixar um que só o servidor fora do ar pode ter ou apagar uma versão. Traga o servidor de volta. Tire-o da lista só se ele não for voltar: o que só ele tinha se perde.

**Retirar um servidor:** com todos no ar (se algum esteve fora há pouco, espere 10 minutos, para ele receber o que perdeu), tire o endereço da lista nos que ficam e reinicie-os. Retire um por vez e espere `Mudança de servidores: terminada` em `paiol estado` antes do próximo. Para pôr de volta um servidor retirado, **esvazie antes a pasta de dados dele**. Com os dados antigos, uma gravação que falhou antes da retirada pode reaparecer como a versão mais nova, e uma exclusão que falhou pode tirar arquivos e versões sem trava. As versões travadas não se perdem, mas, até a mudança terminar, ler a versão `null` de um arquivo travado pode mostrar outro conteúdo, e gravar ou apagar nele pode dar erro 503 ou `AccessDenied`. Depois, se for mais novo que o travado, o outro conteúdo fica como uma versão separada, que dá para apagar. Ela não recebe o prazo padrão do balde: se quiser protegê-la, trave-a.

| Servidores | Cópias | Pode cair | Espaço útil |
|---|---|---|---|
| 1 | 1 | nenhum | 100% |
| 2 | 2 | lê com 1 fora, mas não grava | 50% |
| 3 | 3 | 1 | 33% |
| 6 | 3 | 1 com garantia | 33% |

Remover um balde em cluster leva uns 6 segundos: o Paiol espera para ter certeza de que nenhum arquivo está chegando nele.

Um servidor fora do ar por 9 dias ou mais se recusa a voltar com os dados antigos, para não ressuscitar arquivos apagados. Esvazie a pasta de dados dele e inicie de novo.

## Segurança

- Todo conteúdo é cifrado no disco com AES-256-GCM, com uma chave por arquivo. Alteração ou dano é detectado na leitura; em cluster, outra cópia assume.
- Pedidos exigem assinatura AWS V4. Cada chave alcança só os baldes indicados, para ler ou gravar.
- Baldes nascem privados. Balde público permite baixar arquivos pelo link, nunca listar ou gravar.
- **Nomes de arquivos, tamanhos, metadados e etiquetas não são cifrados no disco.** Não ponha dados pessoais neles.
- A porta 9001 (conversa entre servidores) exige assinatura, mas deve ficar só na rede privada. O Docker publica portas por fora do `ufw`: confira o `IP_PRIVADO`.
- Os comandos de administração só funcionam de dentro do servidor, mesmo com a senha certa.
- Balde público ocupa no máximo metade dos pedidos simultâneos. O Paiol não limita acessos por IP: contra ataques de volume, ponha uma CDN ou um firewall na frente.
- Arquivos HTML em balde público abrem no navegador como página do seu domínio. Use um domínio só para o Paiol, separado do seu sistema.
- Não há cota por chave: quem pode gravar pode encher o disco (até o limite de `PAIOL_MIN_LIVRE_MB`).
- A conversa entre servidores é assinada nos dois sentidos, mas nomes de arquivos trafegam legíveis se a rede não for cifrada. Prefira WireGuard.
- O contêiner roda sem root e com o sistema de arquivos somente leitura.

## Backup

Replicação não é backup: um arquivo apagado some de todas as cópias. Copie para outro lugar com `rclone sync` ou `aws s3 sync`, usando uma chave de leitura. Uma cópia crua da pasta de dados só é confiável com o Paiol parado.

## Atualizar

```sh
cd paiol
cp .env ~/paiol.env.copia
git pull
sudo ./instalar.sh
```

O instalador já traz suas respostas anteriores: é só confirmar com Enter. Os arquivos ficam no lugar, e o serviço para por alguns segundos. Não volte para uma versão anterior depois de usar o Porão, porque ela não enxerga os arquivos que estão no HD, nem depois de ligar o [versionamento](#versões-desfazer-uma-troca-ou-exclusão) em algum balde, porque ela pode apagar versões guardadas. Uma versão anterior também não conhece as [etiquetas](#etiquetas-organizar-arquivos-e-baldes): elas podem se perder. E ignora a [trava](#trava-impedir-que-um-arquivo-seja-apagado): pode apagar arquivos travados.

**Em cluster**, atualize um servidor por vez, sem parar no meio, e espere cada um aparecer no ar em `paiol estado` antes do próximo. Com 3 ou mais servidores, ler e gravar arquivos funciona o tempo todo. Vindo da versão 0.2 ou anterior, até todos estarem atualizados:

- criar, remover ou configurar um balde pode responder erro 503;
- listar arquivos em um servidor já atualizado responde erro 503 enquanto outro está fora do ar, ou seja, pelos segundos que cada um leva para reiniciar, e até 3 segundos depois.

Depois do último, espere `paiol estado` mostrar `Mudança de servidores: terminada` antes de desligar outro servidor. Com poucos arquivos leva cerca de um minuto; com muitos, o tempo de o reparo conferir todos. Isso acontece uma vez só: nas próximas atualizações, um servidor fora não atrapalha a listagem.

## Resolver problemas

Comece pelos registros:

```sh
sudo docker compose logs --tail 50 paiol
```

| O que aparece | O que fazer |
|---|---|
| `SignatureDoesNotMatch` | segredo errado, ou um proxy no caminho trocou o cabeçalho `Host` |
| `InvalidAccessKeyId` | a chave foi removida ou digitada errado: `paiol chave listar` |
| `AccessDenied` | a chave não alcança esse balde, ou é só de leitura; ao apagar uma versão, ela pode estar [travada](#trava-impedir-que-um-arquivo-seja-apagado) |
| `RequestTimeTooSkewed` | relógio errado no cliente ou no servidor; ative o NTP |
| O cliente procura `balde.arquivos.exemplo.com.br` | ligue o modo "path style" no cliente, como nos exemplos de [Usar](#usar) |
| `InsufficientStorage` | disco cheio; o Paiol reserva 1 GB (`PAIOL_MIN_LIVRE_MB`) |
| `ServiceUnavailable` | em cluster, há servidores demais fora do ar, ou um só fora antes de a mudança de servidores terminar: `paiol estado` |
| `arquivos sem nenhuma cópia boa`, em `paiol estado` | o conteúdo se estragou em todos os servidores que o tinham. Os registros do servidor dessa linha dizem o balde e o nome (`arquivo sem nenhuma cópia boa`). Envie o arquivo de novo ou apague-o; o resto não é afetado. Não retire esse servidor antes. Depois de uma mudança de servidores, baixá-lo pode responder que ele não existe |
| `registros recusados pela trava de objetos`, em `paiol estado` | um servidor guarda algo que uma versão [travada](#trava-impedir-que-um-arquivo-seja-apagado) impede de levar aos outros, em geral a sobra de uma operação que falhou. Costuma sumir na volta seguinte do reparo. Se continuar, veja nos registros do servidor dessa linha o balde e o nome (`a trava de objetos recusou um registro`), e não retire nenhum servidor antes de resolver |
| "PAIOL_CHAVE_MESTRA diferente" | o `.env` não é o original; restaure a sua cópia |
| "O HD está montado?" | monte o HD do Porão e rode `sudo docker compose up -d` |
| HTTPS não funciona | confira se o domínio aponta para o servidor, as portas 80 e 443 e `sudo docker compose logs caddy` |

## Desinstalar

```sh
sudo docker compose down
```

Isso para o Paiol e **mantém os arquivos**, nas pastas `PAIOL_PASTA_DADOS` e `PAIOL_PASTA_PORAO` do `.env`. Só apague essas pastas depois de copiar para outro lugar o que quiser guardar. Instalações vindas da versão 0.1 guardam os arquivos em um volume do Docker: nelas, `down -v` apaga tudo.

## O que não tem

Regras de expiração (e a API de Lifecycle do S3; o Porão é configurado pela linha de comando), políticas em JSON, ACL por arquivo, KMS, envio por formulário HTML e painel web. Pedidos desses recursos recebem erro claro (`NotImplemented`), em vez de serem ignorados. Gravação condicional (`If-None-Match`) funciona só com um servidor.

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

`s3.go` traz a API; `auth.go`, as assinaturas; `cluster.go`, a replicação; `armazem.go`, o disco; `versoes.go`, o versionamento; `etiquetas.go`, as etiquetas; `trava.go`, a trava de objetos; `porao.go`, o Porão; `cripto.go`, a cifra. Dependências em `terceiros/`: [bbolt](https://github.com/etcd-io/bbolt) (MIT) e golang.org/x/sys (BSD).
