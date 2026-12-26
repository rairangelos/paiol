FROM golang:1.27-alpine AS compilar
WORKDIR /src
COPY . .
# As dependências vêm em terceiros/: a compilação não baixa nada da internet.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /paiol . && mkdir /vazio

FROM scratch
COPY --from=compilar /paiol /paiol
COPY --from=compilar --chown=65532:65532 /vazio /dados
COPY --from=compilar --chown=65532:65532 /vazio /porao
USER 65532:65532
VOLUME ["/dados", "/porao"]
EXPOSE 9000
HEALTHCHECK --interval=15s --timeout=10s --start-period=5s CMD ["/paiol", "saude"]
ENTRYPOINT ["/paiol"]
CMD ["servir"]
