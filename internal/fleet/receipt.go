package fleet

import (
	"context"

	"infershift/internal/model"
	"infershift/internal/store"
)

func (s Service) CommandResult(ctx context.Context, a Actor, id string) (Result, error) {
	if !model.ID.MatchString(id) {
		return Result{}, model.Fail(400, "invalid-id")
	}
	row, err := store.Get[receipt](ctx, s.DB, "fleet-receipts/"+a.Domain+id)
	return row.Result, err
}
