package s3

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// renewBefore is how long before their end temporary credentials are renewed.
const renewBefore = 5 * time.Minute

// signer signs as the SDK does, and starts over with new credentials. The SDK
// keeps the key it made of a secret for as long as the access key ID is the
// same, and that of R2's temporary credentials always is.
type signer struct{ last atomic.Pointer[signedWith] }

type signedWith struct {
	aws.Credentials
	*v4.Signer
}

func (s *signer) SignHTTP(ctx context.Context, c aws.Credentials, r *http.Request, payloadHash, service, region string, at time.Time, opts ...func(*v4.SignerOptions)) error {
	with := s.last.Load()
	if with == nil || with.Credentials != c {
		with = &signedWith{c, v4.NewSigner()}
		s.last.Store(with)
	}
	return with.SignHTTP(ctx, c, r, payloadHash, service, region, at, opts...)
}
