//go:generate sqlc generate -f ../../../../sqlc.yaml

package metadata

import "embed"

//go:embed sql/migrations/*.sql
var migrationsFS embed.FS
