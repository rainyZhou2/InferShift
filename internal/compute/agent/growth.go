package agent

import (
	"context"
	"errors"
	"strconv"
	"time"

	"infershift/internal/compute"
	"infershift/internal/model"
)

const ticket = "infershift.io/ticket"

func (k kube) submit(ctx context.Context, q compute.Growth, state string) error {
	if k.control.client == nil {
		return errors.New("growth controller unavailable")
	}
	var result compute.Result
	if err := k.control.call(ctx, "POST", "/v1/compute/growth", q, &result, q.Header); err != nil {
		return err
	}
	if result.ID != q.ID || result.State != state || result.Version != q.Version {
		return errors.New("unconfirmed growth request")
	}
	return nil
}

func (k kube) arm(ctx context.Context, i compute.Intent, m meta) (compute.Growth, error) {
	q := compute.Growth{Header: compute.Header{RequestID: model.NewID(), Version: k.plan.Generation}, Cluster: i.Spec.Cluster, UID: k.plan.UID, ID: i.Spec.ID, Digest: i.Digest(), ResourceVersion: m.ResourceVersion, ObjectUID: m.UID, DeviceHash: k.plan.DeviceHash}
	if m.UID == "" || m.ResourceVersion == "" || k.plan.DrainPending || time.Now().Unix() >= k.expansionUntil {
		return q, errors.New("growth fenced")
	}
	return q, k.submit(ctx, q, "ARMED")
}

func (k kube) settle(ctx context.Context, q compute.Growth, m meta) error {
	if m.UID != q.ObjectUID || m.Labels[owner] != q.ID || m.ResourceVersion == "" || q.ResourceVersion == m.ResourceVersion {
		return errors.New("pending write was not fenced")
	}
	q.Ticket = q.RequestID
	q.RequestID = model.NewID()
	q.ReadVersion = m.ResourceVersion
	return k.submit(ctx, q, "RESOLVED")
}

func (k kube) fence(ctx context.Context, path string, d deployment, q compute.Growth) error {
	m := d.Metadata
	if m.UID != q.ObjectUID || m.Labels[owner] != q.ID {
		return errors.New("pending object changed")
	}
	// Invalidate the exact precondition held by an interrupted writer before clearing its ticket.
	if m.ResourceVersion == q.ResourceVersion {
		patch := object{"metadata": object{"resourceVersion": m.ResourceVersion, "annotations": object{"infershift.io/revoked": q.RequestID}}}
		if err := k.call(ctx, "PATCH", path, patch, nil, compute.Header{}); err != nil {
			return err
		}
		var read deployment
		if err := k.get(ctx, path, &read); err != nil {
			return err
		}
		m = read.Metadata
	}
	return k.settle(ctx, q, m)
}

func (k kube) grow(ctx context.Context, i compute.Intent, m meta, path string, patch object) (deployment, error) {
	var updated deployment
	q, err := k.arm(ctx, i, m)
	if err != nil {
		return updated, err
	}
	annotations := patch["metadata"].(object)["annotations"].(map[string]string)
	annotations[ticket] = q.RequestID
	annotations["infershift.io/cluster-generation"] = strconv.FormatInt(q.Version, 10)
	if time.Now().Unix() >= k.expansionUntil {
		return updated, errors.New("device evidence expired")
	}
	if err = k.call(ctx, "PATCH", path, patch, nil, compute.Header{}); err != nil {
		return updated, err
	}
	if err = k.get(ctx, path, &updated); err != nil {
		return updated, err
	}
	if err = k.settle(ctx, q, updated.Metadata); err != nil {
		return updated, err
	}
	if updated.Metadata.Annotations[ticket] != q.RequestID {
		return updated, errors.New("growth superseded")
	}
	return updated, nil
}
