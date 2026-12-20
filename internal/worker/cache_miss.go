package worker

import (
	"google.golang.org/protobuf/proto"

	v1 "github.com/lobehub/lobehub-go/gen/lobehub/loop/v1"
)

// The host emits exactly this proof before reserving an attempt. Even
// zero-valued usage, output, or dispatch metadata makes a miss ambiguous.
// The caller must also wait for clean EOF before expanding the prefix.
func cacheMissProof(q *v1.StreamModelRequest, f *v1.StreamModelResponse) bool {
	return q.BaseDigest != "" && q.RetainPrefix > 0 && q.PlanDigest != "" &&
		proto.Equal(f, &v1.StreamModelResponse{
			AttemptId: q.AttemptId, Seq: 1, Complete: true,
			Evidence: &v1.RequestEvidence{Digest: q.PlanDigest, Disposition: "not_sent", ErrorClass: "cache_miss"},
		})
}
