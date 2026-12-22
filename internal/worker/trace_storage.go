package worker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/logging"
)

// All bodies are already compressed. The archive implementation accepts only
// the scoped immutable object names produced by the trace writer.
type traceArchive interface {
	Put(context.Context, string, []byte) error
	Get(context.Context, string) ([]byte, error)
	Delete(context.Context, string) error
}

type TraceS3Config struct {
	Endpoint, Region, Bucket     string
	AccessKeyID, SecretAccessKey string
	EnablePathStyle              string
}

type traceS3 struct {
	client *s3.Client
	bucket *string
}

var (
	errTraceObjectInvalid     = errors.New("invalid trace object path, size or format")
	errTraceObjectConflict    = errors.New("trace object already has different content")
	errTraceObjectCorrupt     = errors.New("trace object integrity check failed")
	errTraceObjectUnavailable = errors.New("trace storage request failed")
	errTraceConfig            = errors.New("invalid or incomplete LOOP_TRACE_S3 configuration")
	traceBucketName           = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	traceRegionName           = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}$`)
	traceObjectScope          = regexp.MustCompile(`^agent-traces/v1/[0-9a-f]{64}/[0-9a-f]{64}/$`)
	traceObjectName           = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]*\.zst$`)
	traceExportName           = regexp.MustCompile(`^snapshot(-[0-9]+)?\.json\.zst$`)
)

func openTraceArchive(cfg Config) (traceArchive, error) {
	c := cfg.TraceS3
	if c == (TraceS3Config{}) {
		return nil, nil
	}
	for _, v := range []string{c.Endpoint, c.Region, c.Bucket, c.AccessKeyID, c.SecretAccessKey} {
		if v == "" || strings.TrimSpace(v) != v || strings.ContainsAny(v, "\r\n\t\x00") {
			return nil, errTraceConfig
		}
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") ||
		u.Scheme != "https" && (u.Scheme != "http" || !(u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback())) ||
		!traceBucketName.MatchString(c.Bucket) || strings.Contains(c.Bucket, "..") || strings.Contains(c.Bucket, ".-") ||
		strings.Contains(c.Bucket, "-.") || net.ParseIP(c.Bucket) != nil || !traceRegionName.MatchString(c.Region) {
		return nil, errTraceConfig
	}
	pathStyle := false
	if c.EnablePathStyle != "" {
		pathStyle, err = strconv.ParseBool(c.EnablePathStyle)
		if err != nil {
			return nil, errTraceConfig
		}
	}
	// Never load ambient credentials or follow redirects to a different
	// object store. The durable delivery queue owns retries and backoff.
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(strings.TrimSuffix(c.Endpoint, "/")), Region: c.Region, UsePathStyle: pathStyle,
		Credentials:                    credentials.NewStaticCredentialsProvider(c.AccessKeyID, c.SecretAccessKey, ""),
		DisableMultiRegionAccessPoints: true, Retryer: aws.NopRetryer{}, Logger: logging.Nop{},
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		HTTPClient: &http.Client{Transport: http.DefaultTransport, Timeout: 45 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	})
	return &traceS3{client: client, bucket: aws.String(c.Bucket)}, nil
}

func traceObjectLimit(key string) int64 {
	i := strings.LastIndexByte(key, '/') + 1
	if len(key) > 1024 || !traceObjectScope.MatchString(key[:i]) || !traceObjectName.MatchString(key[i:]) || strings.Contains(key[i:], "..") {
		return 0
	}
	if traceExportName.MatchString(key[i:]) {
		return (64 << 20) + (1 << 20)
	}
	return (8 << 20) + (64 << 10)
}

func zstdObject(body []byte) bool {
	return len(body) > 4 && bytes.Equal(body[:4], []byte{0x28, 0xb5, 0x2f, 0xfd})
}

func traceStorageError(ctx context.Context) error {
	// SDK errors can include request paths, credentials and provider-supplied
	// text. Expose only the bounded failure category to logs and diagnostics.
	if err := ctx.Err(); err != nil {
		return err
	}
	return errTraceObjectUnavailable
}

// Successful conditional writes check the provider digest or read back the
// bytes when the provider lacks a checksum response.
func (*traceS3) verifiesWrites() bool { return true }
func traceStorageVerified(a traceArchive) bool {
	verified, ok := a.(interface{ verifiesWrites() bool })
	return ok && verified.verifiesWrites()
}

// Some S3-compatible servers explicitly reject x-amz-checksum-sha256.
// Only that capability error may use a read-back verification path. A
// digest mismatch or authorization error must never trigger another PUT.
func unsupportedTraceChecksum(err error) bool {
	var status interface{ HTTPStatusCode() int }
	var api smithy.APIError
	if !errors.As(err, &status) || !errors.As(err, &api) ||
		(status.HTTPStatusCode() != http.StatusBadRequest && status.HTTPStatusCode() != http.StatusNotImplemented) {
		return false
	}
	switch api.ErrorCode() {
	case "NotImplemented", "InvalidArgument", "UnsupportedHeader", "InvalidRequest":
		return strings.Contains(strings.ToLower(api.ErrorMessage()), "checksum")
	}
	return false
}

func (s *traceS3) Put(ctx context.Context, key string, body []byte) error {
	if int64(len(body)) > traceObjectLimit(key) || !zstdObject(body) {
		return errTraceObjectInvalid
	}
	sum := sha256.Sum256(body)
	checksum := base64.StdEncoding.EncodeToString(sum[:])
	input := &s3.PutObjectInput{
		Bucket: s.bucket, Key: &key, Body: bytes.NewReader(body), ContentLength: aws.Int64(int64(len(body))),
		ContentType: aws.String("application/zstd"), IfNoneMatch: aws.String("*"),
		ChecksumSHA256: &checksum, Metadata: map[string]string{"sha256": hex.EncodeToString(sum[:])},
	}
	output, err := s.client.PutObject(ctx, input)
	if unsupportedTraceChecksum(err) {
		input.Body = bytes.NewReader(body)
		input.ChecksumSHA256 = nil
		output, err = s.client.PutObject(ctx, input)
	}
	if err != nil {
		var response interface{ HTTPStatusCode() int }
		if !errors.As(err, &response) || (response.HTTPStatusCode() != http.StatusPreconditionFailed && response.HTTPStatusCode() != http.StatusConflict) {
			return traceStorageError(ctx)
		}
	} else if input.ChecksumSHA256 != nil && output.ChecksumSHA256 != nil {
		if *output.ChecksumSHA256 != checksum {
			return errTraceObjectCorrupt
		}
		return nil
	}
	// A lost acknowledgement or a store that omits the returned checksum
	// requires reading the original object. Never retry with an overwrite.
	stored, err := s.Get(ctx, key)
	if err != nil {
		return err
	}
	if !bytes.Equal(stored, body) {
		return errTraceObjectConflict
	}
	return nil
}

func (s *traceS3) Get(ctx context.Context, key string) ([]byte, error) {
	limit := traceObjectLimit(key)
	if limit == 0 {
		return nil, errTraceObjectInvalid
	}
	output, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: s.bucket, Key: &key})
	if err != nil {
		return nil, traceStorageError(ctx)
	}
	defer output.Body.Close()
	if output.ContentLength != nil && *output.ContentLength > limit {
		return nil, errTraceObjectCorrupt
	}
	data, err := io.ReadAll(io.LimitReader(output.Body, limit+1))
	if err != nil {
		return nil, traceStorageError(ctx)
	}
	if int64(len(data)) > limit || !zstdObject(data) || (output.ContentLength != nil && *output.ContentLength != int64(len(data))) {
		return nil, errTraceObjectCorrupt
	}
	sum := sha256.Sum256(data)
	if output.Metadata["sha256"] != hex.EncodeToString(sum[:]) || (output.ChecksumSHA256 != nil && *output.ChecksumSHA256 != base64.StdEncoding.EncodeToString(sum[:])) {
		return nil, errTraceObjectCorrupt
	}
	return data, nil
}

func (s *traceS3) Delete(ctx context.Context, prefix string) error {
	if !traceObjectScope.MatchString(prefix) {
		return errTraceObjectInvalid
	}
	input := &s3.ListObjectsV2Input{Bucket: s.bucket, Prefix: &prefix, MaxKeys: aws.Int32(1000)}
	for {
		page, err := s.client.ListObjectsV2(ctx, input)
		if err != nil {
			return traceStorageError(ctx)
		}
		if len(page.Contents) > 1000 || (aws.ToBool(page.IsTruncated) && (aws.ToString(page.NextContinuationToken) == "" || aws.ToString(page.NextContinuationToken) == aws.ToString(input.ContinuationToken))) {
			return errTraceObjectCorrupt
		}
		objects := make([]types.ObjectIdentifier, 0, len(page.Contents))
		for _, item := range page.Contents {
			key := aws.ToString(item.Key)
			if !strings.HasPrefix(key, prefix) || traceObjectLimit(key) == 0 {
				return errTraceObjectInvalid
			}
			objects = append(objects, types.ObjectIdentifier{Key: item.Key})
		}
		if len(objects) > 0 {
			result, err := s.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: s.bucket, Delete: &types.Delete{Objects: objects, Quiet: aws.Bool(true)}})
			if err != nil || len(result.Errors) > 0 {
				return traceStorageError(ctx)
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil
		}
		input.ContinuationToken = page.NextContinuationToken
	}
}
