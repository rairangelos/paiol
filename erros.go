package main

import (
	"context"
	"encoding/xml"
	"errors"
	"log/slog"
	"net/http"
)

type Erro struct {
	Cod    string
	Msg    string
	Status int
}

func (e *Erro) Error() string { return e.Cod + ": " + e.Msg }

var (
	eAcesso                 = &Erro{"AccessDenied", "Acesso negado.", 403}
	eChaveInvalida          = &Erro{"InvalidAccessKeyId", "Esta chave de acesso não existe.", 403}
	eAssinatura             = &Erro{"SignatureDoesNotMatch", "A assinatura não confere. Verifique o segredo e o endereço usado.", 403}
	eAssinaturaV2           = &Erro{"InvalidRequest", "Use assinatura AWS4-HMAC-SHA256 (V4).", 400}
	eAutorizacaoMalFeita    = &Erro{"AuthorizationHeaderMalformed", "Autorização malformada.", 400}
	eCabecalhoSemAssinatura = &Erro{"AccessDenied", "Há cabeçalhos x-amz-* que não foram assinados.", 403}
	eLinkVencido            = &Erro{"AccessDenied", "O link expirou.", 403}
	eRelogio                = &Erro{"RequestTimeTooSkewed", "O relógio do cliente está muito diferente do servidor.", 403}
	ePedido                 = &Erro{"InvalidRequest", "Pedido inválido.", 400}
	eArgumento              = &Erro{"InvalidArgument", "Argumento inválido.", 400}
	eXML                    = &Erro{"MalformedXML", "XML inválido.", 400}
	eSHA                    = &Erro{"XAmzContentSHA256Mismatch", "O SHA-256 informado não confere com o conteúdo.", 400}
	eMD5                    = &Erro{"BadDigest", "A soma de verificação não confere com o conteúdo.", 400}
	eSemTamanho             = &Erro{"MissingContentLength", "Informe o Content-Length.", 411}
	eGrande                 = &Erro{"EntityTooLarge", "Conteúdo maior que o permitido.", 400}
	ePequeno                = &Erro{"EntityTooSmall", "Cada parte, menos a última, precisa ter ao menos 5 MiB.", 400}
	eParte                  = &Erro{"InvalidPart", "Uma das partes não existe ou o ETag não confere.", 400}
	eOrdemPartes            = &Erro{"InvalidPartOrder", "As partes devem vir em ordem crescente.", 400}
	eSemEnvio               = &Erro{"NoSuchUpload", "Este envio em partes não existe.", 404}
	eSemBalde               = &Erro{"NoSuchBucket", "Este balde não existe.", 404}
	eSemObjeto              = &Erro{"NoSuchKey", "Este objeto não existe.", 404}
	eSemVersao              = &Erro{"NoSuchVersion", "Esta versão não existe.", 404}
	eMarcador               = &Erro{"MethodNotAllowed", "Esta versão é um marcador de exclusão: não tem conteúdo.", 405}
	eNomeBalde              = &Erro{"InvalidBucketName", "Nome de balde inválido.", 400}
	eBaldeExiste            = &Erro{"BucketAlreadyOwnedByYou", "Este balde já existe.", 409}
	eBaldeCheio             = &Erro{"BucketNotEmpty", "O balde não está vazio.", 409}
	eNomeObjeto             = &Erro{"KeyTooLongError", "Nome de objeto inválido (até 1024 bytes, UTF-8).", 400}
	eCondicao               = &Erro{"PreconditionFailed", "Uma das condições não foi atendida.", 412}
	eFaixa                  = &Erro{"InvalidRange", "Faixa fora do tamanho do objeto.", 416}
	eMetodo                 = &Erro{"MethodNotAllowed", "Método não permitido.", 405}
	eNaoImplementado        = &Erro{"NotImplemented", "O Paiol ainda não oferece este recurso.", 501}
	eOcupado                = &Erro{"SlowDown", "Muitos pedidos ao mesmo tempo. Tente de novo.", 503}
	eIndisponivel           = &Erro{"ServiceUnavailable", "Servidores insuficientes no ar. Tente de novo.", 503}
	eMudanca                = &Erro{"ServiceUnavailable", "Há um servidor fora do ar, ou com outra lista de servidores, e a mudança ou atualização dos servidores ainda não terminou: a resposta poderia sair incompleta. Traga o servidor de volta. Só se ele não for voltar, tire-o da lista em todos os outros. Acompanhe com: paiol estado", 503}
	eDisco                  = &Erro{"InsufficientStorage", "Não há espaço em disco.", 507}
	eInterno                = &Erro{"InternalError", "Erro interno.", 500}

	errTamanho = &Erro{"IncompleteBody", "O tamanho recebido difere do Content-Length.", 400}
)

func paraErro(err error) *Erro {
	var e *Erro
	var mb *http.MaxBytesError
	switch {
	case errors.As(err, &e):
		return e
	case errors.As(err, &mb):
		return eGrande
	case errors.Is(err, errSemEspaco):
		return eDisco
	case errors.Is(err, errMudanca):
		return eMudanca
	case errors.Is(err, errQuorum):
		return eIndisponivel
	case errors.Is(err, errTravada):
		return eTravado
	case errors.Is(err, errNaoExiste):
		return eSemObjeto
	case errors.Is(err, context.Canceled):
		return ePedido
	}
	slog.Error("erro interno", "erro", err)
	return eInterno
}

type xmlErro struct {
	XMLName  xml.Name `xml:"Error"`
	Code     string
	Message  string
	Resource string
	Request  string `xml:"RequestId"`
}
