package s3

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"

	"github.com/jackeddisciple/pipberry/internal/store"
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

var errOutdated = errors.New("s3: refused, and the credentials ran out or are about to")

// outdated says whether r was signed with credentials that were due for
// renewal, or have been renewed since.
func (s *signer) outdated(r *http.Request) bool {
	with := s.last.Load()
	return with != nil && (with.Expired() || with.SessionToken != r.Header.Get("X-Amz-Security-Token"))
}

// supplier hands out credentials. Without any a request is not sent, and only
// the log can say why.
type supplier struct {
	aws.CredentialsProvider
	tally *store.Tally
}

func (s supplier) Retrieve(ctx context.Context) (aws.Credentials, error) {
	c, err := s.CredentialsProvider.Retrieve(ctx)
	if err != nil {
		p, _ := ctx.Value(purposeKey{}).(purpose)
		s.tally.Saw(store.Exchange{Key: p.key, Attempt: p.attempt, Outcome: store.Ambiguous, Err: err})
	}
	return c, err
}
