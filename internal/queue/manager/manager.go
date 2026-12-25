package manager

import (
	"time"

	"gorm.io/gorm"
)

type manager struct {
	db  *gorm.DB
	now func() time.Time
}

func (m manager) currentTime() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}
