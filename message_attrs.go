package danube

// Standard Danube message attribute keys used by request-reply and agent workflows.
const (
	AttrCorrelationID    = "x-danube-correlation-id"
	AttrReplyTo          = "x-danube-reply-to"
	AttrParentMsgID      = "x-danube-parent-msg-id"
	AttrRootMsgID        = "x-danube-root-msg-id"
	AttrDeadlineMs       = "x-danube-deadline-ms"
	AttrComputeCostUnits = "x-danube-compute-cost-units"
	AttrCheckpointB64    = "x-danube-checkpoint-b64"
)

