DB_HOST := localhost
DB_PORT := 5432
DB_USER := Arbaz
DB_NAME := livehandoff

.PHONY: migrate

migrate:
	psql -h $(DB_HOST) \
		-p $(DB_PORT) \
		-U $(DB_USER) \
		-d $(DB_NAME) \
		-v ON_ERROR_STOP=1 \
		--single-transaction \
		$(foreach file,$(sort $(wildcard migrations/*.sql)),-f $(file))