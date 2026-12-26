#!/usr/bin/env bash
# Instala o Paiol neste servidor. Pode ser rodado de novo para mudar as
# escolhas: senhas e dados existentes são mantidos. Nunca formata nem apaga disco.
set -euo pipefail
cd "$(dirname "$0")"

COMPILAR=1 SUBIR=1
for a in "$@"; do
  case "$a" in
    --sem-compilar) COMPILAR=0 ;;
    --so-configurar) SUBIR=0 ;;
    *) echo "Uso: ./instalar.sh [--so-configurar] [--sem-compilar]"; exit 2 ;;
  esac
done

erro() { echo "erro: $*" >&2; exit 1; }
perguntar() { # texto, padrão -> RESP
  local p=""; [ -n "$2" ] && p=" [$2]"
  read -r -p "$1$p: " RESP || erro "a instalação precisa das suas respostas"
  RESP="${RESP:-$2}"
}
sim() { # texto, padrão (s|n)
  while :; do
    perguntar "$1 (s/n)" "$2"
    case "${RESP,,}" in s|sim) return 0 ;; n|nao|não) return 1 ;; esac
    echo "  Responda s ou n."
  done
}
valor() { [ -f .env ] && sed -n "s/^$1=//p" .env | tail -1 || true; }
por() { # grava NOME=valor no .env novo; vazio remove
  sed -i "/^$1=/d" "$NOVO"; [ -z "$2" ] || printf '%s=%s\n' "$1" "$2" >> "$NOVO"
}

[ "$(id -u)" = 0 ] || erro "rode como administrador: sudo ./instalar.sh"
command -v docker >/dev/null || erro "instale o Docker primeiro: https://docs.docker.com/engine/install/"
docker compose version >/dev/null 2>&1 || erro "falta o Docker Compose (docker compose version)"
docker info >/dev/null 2>&1 || erro "o Docker não está rodando"

# ---------- discos ----------
# Uma linha por disco montado: tipo|montagem|dispositivo|livre em bytes|total em bytes
listar_discos() {
  if [ -n "${PAIOL_TESTE_DISCOS:-}" ]; then cat "$PAIOL_TESTE_DISCOS"; return; fi
  local vistos=" " disp tipo_fs total livre mont rota tipo
  while read -r disp tipo_fs total _ livre _ mont; do
    case "$disp" in /dev/zram*) continue ;; /dev/*) ;; *) continue ;; esac
    ((total > 2000000)) || continue # menos de 2 GB não serve para guardar arquivos
    case "$tipo_fs" in squashfs|iso9660|vfat|overlay) continue ;; esac
    case "$mont" in /boot*|/snap/*|/etc/*) continue ;; esac
    case "$vistos" in *" $disp "*) continue ;; esac
    vistos="$vistos$disp "
    # -s segue até o disco físico, atravessando partição, LVM e RAID
    rota=$(lsblk -snro TYPE,ROTA "$disp" 2>/dev/null | awk '$1=="disk"{ if ($2==1) r=1; else if (r=="") r=0 } END{print r}')
    case "$rota" in 1) tipo=HD ;; 0) tipo=SSD ;; *) tipo="?" ;; esac
    echo "$tipo|$mont|$disp|$((livre * 1024))|$((total * 1024))"
  done < <(df -PTk 2>/dev/null | tail -n +2)
}
gb() { awk -v b="$1" 'BEGIN{printf "%.0f GB", b/1e9}'; }

mapfile -t DISCOS < <(listar_discos)
[ "${#DISCOS[@]}" -gt 0 ] || erro "não encontrei nenhum disco montado"

echo
echo "Discos deste servidor:"
printf '  %-4s %-9s %-22s %10s %10s  %s\n' "Nº" TIPO PASTA LIVRE TOTAL DISPOSITIVO
i=0
for d in "${DISCOS[@]}"; do
  i=$((i + 1)); IFS='|' read -r t m v l to <<< "$d"
  [ "$t" = "?" ] && t="não sei"
  printf '  %-4s %-9s %-22s %10s %10s  %s\n' "$i)" "$t" "$m" "$(gb "$l")" "$(gb "$to")" "$v"
done
if [ -z "${PAIOL_TESTE_DISCOS:-}" ]; then
  SOLTOS=$(lsblk -dnpo NAME,SIZE,TYPE 2>/dev/null | awk '$3=="disk" && $1 !~ /zram|loop|ram[0-9]/ {print $1, $2}' | while read -r n s; do
    lsblk -nro MOUNTPOINT "$n" | grep -q . || { lsblk -nro FSTYPE "$n" | grep -qE 'LVM|raid|swap|crypto|zfs' || echo "  $n ($s)"; }; done || true)
  [ -z "$SOLTOS" ] || printf '\nHá discos sem uso, que só aparecem na lista depois de formatados e montados:\n%s\n' "$SOLTOS"
fi
if [ "$(systemd-detect-virt 2>/dev/null || true)" != none ] && command -v systemd-detect-virt >/dev/null; then
  echo; echo "Este parece ser um servidor virtual. Nele o tipo do disco pode vir errado: confira no painel da hospedagem."
fi
echo

campo() { echo "${DISCOS[$(($1 - 1))]}" | cut -d'|' -f"$2"; }
escolher() { # texto, padrão -> RESP (número válido)
  while :; do
    perguntar "$1" "$2"
    [[ "$RESP" =~ ^[0-9]{1,3}$ ]] && ((10#$RESP >= 1 && 10#$RESP <= ${#DISCOS[@]})) && { RESP=$((10#$RESP)); return; }
    echo "  Digite um número de 1 a ${#DISCOS[@]}."
  done
}
melhor() { # tipo, número a ignorar -> disco desse tipo com mais espaço livre
  local i=0 r="" max=-1 t l
  for d in "${DISCOS[@]}"; do
    i=$((i + 1)); IFS='|' read -r t _ _ l _ <<< "$d"
    if [ "$t" = "$1" ] && [ "$i" != "${2:-0}" ] && ((l > max)); then r=$i max=$l; fi
  done; echo "$r"
}
pasta_em() { local m; m=$(campo "$1" 2); [ "$m" = / ] && echo "/srv/$2" || echo "$m/$2"; }
disco_de() { # em que disco da lista fica uma pasta -> número
  local i=0 r="" tam=-1 m
  for d in "${DISCOS[@]}"; do
    i=$((i + 1)); m=$(cut -d'|' -f2 <<< "$d")
    if [[ "$1/" = "${m%/}/"* ]] && ((${#m} > tam)); then r=$i tam=${#m}; fi
  done; echo "${r:-1}"
}

# ---------- perguntas ----------
PASTA_DADOS=$(valor PAIOL_PASTA_DADOS) PASTA_PORAO=$(valor PAIOL_PASTA_PORAO) VOLUME=0
if [ -n "$PASTA_DADOS" ]; then
  echo "Os arquivos já ficam em $PASTA_DADOS, e continuam lá."
  RAPIDO=$(disco_de "$PASTA_DADOS")
elif [ -f .env ] && docker volume inspect "$(basename "$PWD" | tr 'A-Z' 'a-z' | tr -cd 'a-z0-9_-')_dados" >/dev/null 2>&1; then
  echo "Já existe um Paiol aqui. Os arquivos continuam no lugar atual."
  VOLUME=1 RAPIDO=$(disco_de "$(docker info -f '{{.DockerRootDir}}')")
else
  P=$(melhor SSD); [ -n "$P" ] || P=$(melhor "?"); [ -n "$P" ] || P=1
  escolher "Em qual disco ficam os arquivos em uso? (o mais rápido, de preferência SSD)" "$P"
  RAPIDO=$RESP PASTA_DADOS=$(pasta_em "$RESP" paiol-dados)
fi

DIAS_ANT=$(valor PAIOL_PORAO_DIAS) DIAS="" PORAO=$(valor PAIOL_PORAO)
echo
if [ "${#DISCOS[@]}" -lt 2 ] && [ -z "$PORAO" ]; then
  echo "Só há um disco montado, então não dá para separar arquivos parados."
  echo "Se um dia colocar um HD, monte-o e rode este instalador de novo."
else
  cat <<T
Porão (opcional): arquivos parados há muito tempo descem para um disco mais
lento e barato. Continuam no mesmo endereço, e voltam sozinhos ao disco rápido
quando alguém os baixa. Vem desligado: só funciona se você quiser.
T
  P=n; [ -n "$PORAO" ] && P=s
  if sim "Quer usar um segundo disco para o Porão?" "$P"; then
    if [ -n "$PORAO" ]; then
      echo "O Porão continua em $PASTA_PORAO."
    else
      while :; do
        P=$(melhor HD "$RAPIDO"); [ -n "$P" ] || P=$([ "$RAPIDO" = 1 ] && echo 2 || echo 1)
        escolher "Qual disco será o Porão? (de preferência HD)" "$P"
        [ "$RESP" != "$RAPIDO" ] && break
        echo "  Esse já é o disco dos arquivos em uso. Escolha outro: no mesmo disco não há ganho."
      done
      [ "$(campo "$RESP" 1)" = SSD ] && echo "  Aviso: esse disco parece ser SSD. Funciona, mas a economia costuma vir de um HD."
      PASTA_PORAO=$(pasta_em "$RESP" paiol-porao) PORAO=/porao
    fi
    P=n; [ -n "$DIAS_ANT" ] && [ "$DIAS_ANT" != 0 ] && P=s
    if sim "Ligar para todos os baldes? (não = você liga só nos que quiser, depois)" "$P"; then
      while :; do
        P=$DIAS_ANT; { [ -n "$P" ] && [ "$P" != 0 ]; } || P=90
        perguntar "Descer depois de quantos dias sem uso?" "$P"
        [[ "$RESP" =~ ^[0-9]{1,5}$ ]] && ((10#$RESP > 0 && 10#$RESP <= 36500)) && break
        echo "  Digite um número de dias, como 90."
      done
      DIAS=$((10#$RESP))
    fi
  elif [ -n "$PORAO" ]; then
    echo "  Para retirar o disco com segurança, os arquivos precisam voltar antes:"
    echo "    docker compose exec paiol /paiol porao esvaziar"
    if sim "  Já rodou esse comando e ele terminou com \"Pronto\"?" n; then
      PORAO="" PASTA_PORAO=""
    else
      echo "  Então mantive o disco e só desliguei a descida automática padrão."
    fi
  fi
fi

echo
echo "Domínio para acesso pela internet, com HTTPS automático (ex.: arquivos.seusite.com.br)."
while :; do
  D=$(valor DOMINIO) 
  perguntar "Domínio (digite - para usar só dentro deste servidor)" "${D:--}"
  [ "$RESP" = - ] && { DOMINIO=""; break; }
  [[ "$RESP" =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?\.[A-Za-z]{2,}$ ]] && { DOMINIO=${RESP,,}; break; }
  echo "  Digite só o domínio, sem https:// nem barra."
done

echo
echo "Resumo:"
echo "  Arquivos em uso: ${PASTA_DADOS:-no lugar atual}"
if [ -n "$PORAO" ]; then
  echo "  Porão:           $PASTA_PORAO"
  [ -n "$DIAS" ] && echo "  Desce após:      $DIAS dias sem uso, em todos os baldes" || echo "  Desce após:      desligado; ligue por balde quando quiser"
else
  echo "  Porão:           não usar"
fi
echo "  Endereço:        ${DOMINIO:+https://$DOMINIO}${DOMINIO:-só neste servidor, http://127.0.0.1:9000}" | sed "s#https://\(.*\)\1\$#https://\1#"
sim "Está certo?" s || { echo "Nada foi mudado."; exit 1; }

# ---------- execução ----------
if [ "$COMPILAR" = 1 ]; then echo; echo "Montando o Paiol..."; docker build -q -t paiol . >/dev/null; fi

umask 077
NOVO=$(mktemp .env.novo.XXXXXX); trap 'rm -f "$NOVO"' EXIT
NOVA=0
if [ -f .env ]; then cat .env > "$NOVO"; else docker run --rm paiol gerar-config > "$NOVO"; NOVA=1; fi
[ -z "$(tail -c1 "$NOVO")" ] || echo >> "$NOVO"
por PAIOL_PASTA_DADOS "$PASTA_DADOS"
por PAIOL_PASTA_PORAO "$PASTA_PORAO"
por PAIOL_PORAO "$PORAO"
por PAIOL_PORAO_DIAS "$DIAS"
por DOMINIO "$DOMINIO"
por COMPOSE_PROFILES "${DOMINIO:+https}"
grep -q '^TZ=' "$NOVO" || por TZ "$(timedatectl show -p Timezone --value 2>/dev/null || cat /etc/timezone 2>/dev/null || echo America/Sao_Paulo)"
for p in "$PASTA_DADOS" "$PASTA_PORAO"; do
  [ -z "$p" ] || { mkdir -p "$p"; chown 65532:65532 "$p"; chmod 700 "$p"; }
done
mv "$NOVO" .env; trap - EXIT

if [ "$SUBIR" = 1 ]; then
  docker compose up -d --no-build --remove-orphans
  for _ in $(seq 30); do docker compose exec -T paiol /paiol saude >/dev/null 2>&1 && break; sleep 1; done
  docker compose exec -T paiol /paiol saude >/dev/null 2>&1 || { docker compose logs --tail 15 paiol; erro "o Paiol não subiu; veja a mensagem acima"; }
fi
echo
echo "Pronto."
[ "$NOVA" = 0 ] || { echo; echo "IMPORTANTE: guarde uma cópia do arquivo $PWD/.env fora deste servidor."; echo "Sem ele, ninguém recupera os arquivos."; }
cat <<T

Próximos passos:
  docker compose exec paiol /paiol balde criar fotos
  docker compose exec paiol /paiol chave criar --nome meu-site --baldes fotos --nivel escrita
T
[ -z "$PORAO" ] || cat <<T
  docker compose exec paiol /paiol porao                    (situação do Porão)
  docker compose exec paiol /paiol balde porao fotos 90     (ligar em um balde)
  docker compose exec paiol /paiol balde porao backups sempre  (balde que mora no HD)
T
