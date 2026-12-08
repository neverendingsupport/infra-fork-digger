package models

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type ReadyHistoricalDrain struct {
	RepositoryID   int64     `gorm:"primaryKey;autoIncrement:false" json:"github_repository_id"`
	AppID          int64     `gorm:"primaryKey;autoIncrement:false" json:"app_id"`
	InstallationID int64     `gorm:"primaryKey;autoIncrement:false" json:"installation_id"`
	FullName       string    `json:"full_name"`
	WriterRevision string    `json:"writer_revision"`
	DrainedAt      time.Time `json:"drained_at"`
	ClosedBefore   time.Time `json:"closed_before"`
	SHA256         string    `json:"sha256"`
}

func (drain ReadyHistoricalDrain) validBoundaries() bool {
	return !drain.ClosedBefore.IsZero() && !drain.DrainedAt.IsZero() &&
		drain.ClosedBefore.Nanosecond() == 0 && drain.DrainedAt.Nanosecond() == 0 &&
		!drain.ClosedBefore.After(drain.DrainedAt) && drain.DrainedAt.Before(time.Now())
}

func (db *Database) InstallReadyHistoricalDrain(ctx context.Context, drain ReadyHistoricalDrain) error {
	if !drain.validBoundaries() {
		return errors.New("invalid historical Ready close and drain boundaries")
	}
	drain.DrainedAt = drain.DrainedAt.UTC()
	drain.ClosedBefore = drain.ClosedBefore.UTC()
	if err := db.GormDB.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&drain).Error; err != nil {
		return err
	}
	stored, err := db.ReadReadyHistoricalDrain(ctx, drain.FullName, drain.AppID, drain.InstallationID)
	if err != nil {
		return err
	}
	if stored == nil || *stored != drain {
		return errors.New("configured historical Ready drain disagrees with the installed attestation")
	}
	return nil
}

func (db *Database) ReadReadyHistoricalDrain(ctx context.Context, fullName string, appID, installationID int64) (*ReadyHistoricalDrain, error) {
	var drain ReadyHistoricalDrain
	err := db.GormDB.WithContext(ctx).Where("full_name = ? AND app_id = ? AND installation_id = ?", fullName, appID, installationID).Take(&drain).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !drain.validBoundaries() {
		return nil, errors.New("stored historical Ready close and drain boundaries are invalid")
	}
	drain.DrainedAt = drain.DrainedAt.UTC()
	drain.ClosedBefore = drain.ClosedBefore.UTC()
	return &drain, nil
}
