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
	SHA256         string    `json:"sha256"`
}

func (db *Database) InstallReadyHistoricalDrain(ctx context.Context, drain ReadyHistoricalDrain) error {
	drain.DrainedAt = drain.DrainedAt.UTC()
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
	drain.DrainedAt = drain.DrainedAt.UTC()
	return &drain, err
}
