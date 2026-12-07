package models

import "gorm.io/gorm"

type DiggerLock struct {
	gorm.Model
	Resource       string `gorm:"index:idx_digger_locked_resource;index:idx_digger_active_lock_resource,where:deleted_at IS NULL"`
	LockId         int    `gorm:"index:idx_digger_lock_id"`
	Organisation   *Organisation
	OrganisationID uint `gorm:"index:idx_digger_lock_id"`
}
