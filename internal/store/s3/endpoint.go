package s3

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go/auth"
	smithyendpoints "github.com/aws/smithy-go/endpoints"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const listedRegion = "us-east-2"

// ownEndpoint answers what the SDK's rules answer, for less. For a region that
// is not in their list, such as "auto", they compile a regular expression for
// each part of AWS, twice in every request. An endpoint of our own depends on
// no region, which then matters to the signature alone.
type ownEndpoint struct{ rules s3.EndpointResolverV2 }

func (o ownEndpoint) ResolveEndpoint(ctx context.Context, p s3.EndpointParameters) (smithyendpoints.Endpoint, error) {
	region := aws.ToString(p.Region)
	p.Region = aws.String(listedRegion)
	e, err := o.rules.ResolveEndpoint(ctx, p)
	if err != nil {
		return e, err
	}
	schemes, _ := auth.GetAuthOptions(&e.Properties)
	for _, s := range schemes {
		if r, ok := smithyhttp.GetSigV4SigningRegion(&s.SignerProperties); ok && r == listedRegion {
			smithyhttp.SetSigV4SigningRegion(&s.SignerProperties, region)
		}
	}
	return e, nil
}
