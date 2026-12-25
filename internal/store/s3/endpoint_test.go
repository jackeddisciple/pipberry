package s3

import (
	"context"
	"reflect"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestOwnEndpointsAreWhatTheSDKSays(t *testing.T) {
	ctx := context.Background()
	rules := s3.NewDefaultEndpointResolverV2()
	for _, region := range []string{"auto", "us-east-1", "eu-west-1", "home-1", listedRegion} {
		for _, url := range []string{"https://account.r2.cloudflarestorage.com", "http://127.0.0.1:9000", "https://storage.example.com/s3"} {
			for _, pathStyle := range []bool{true, false} {
				for name, p := range map[string]s3.EndpointParameters{
					"an object": {Bucket: aws.String("logs"), Key: aws.String("seg/2026/a b+c.seg")},
					"a list":    {Bucket: aws.String("logs"), Prefix: aws.String("cg/")},
					"a bucket":  {Bucket: aws.String("logs"), UseS3ExpressControlEndpoint: aws.Bool(true), DisableAccessPoints: aws.Bool(true)},
					"dots":      {Bucket: aws.String("logs.example.com"), Key: aws.String("a")},
				} {
					p.Region, p.Endpoint, p.ForcePathStyle = aws.String(region), aws.String(url), aws.Bool(pathStyle)
					want, err := rules.ResolveEndpoint(ctx, p)
					if err != nil {
						t.Fatal(err)
					}
					got, err := ownEndpoint{rules}.ResolveEndpoint(ctx, p)
					if err != nil || !reflect.DeepEqual(got, want) {
						t.Errorf("%s in %s at %s, path style %v: %+v, %v, want %+v", name, region, url, pathStyle, got, err, want)
					}
				}
			}
		}
	}
}

func TestUnlistedRegionsCostNoMore(t *testing.T) {
	ctx := context.Background()
	garbage := func(region string) float64 {
		p := s3.EndpointParameters{Bucket: aws.String("logs"), Region: aws.String(region), Endpoint: aws.String("http://127.0.0.1:9000"), ForcePathStyle: aws.Bool(true)}
		return testing.AllocsPerRun(20, func() {
			if _, err := (ownEndpoint{s3.NewDefaultEndpointResolverV2()}).ResolveEndpoint(ctx, p); err != nil {
				t.Fatal(err)
			}
		})
	}
	if auto, listed := garbage("auto"), garbage(listedRegion); auto > listed {
		t.Errorf("%v allocations for auto, %v for %s", auto, listed, listedRegion)
	}
}
