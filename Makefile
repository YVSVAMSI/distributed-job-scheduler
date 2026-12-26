.PHONY: build test demo bench up smoke
build:
	go build -o scheduler .

test:
	@test -n "$(TEST_DATABASE_URL)" || (echo 'Set TEST_DATABASE_URL to a libpq keyword DSN'; exit 1)
	go vet ./...
	go test -count=1 -race ./...

demo: build
	python3 scripts/demo.py

bench: build
	DB_POOL=3 python3 scripts/demo.py --bench --nodes 12 --jobs 10000

up:
	docker compose up --build -d

smoke:
	python3 scripts/smoke.py

.PHONY: evidence
evidence:
	@bash scripts/test-evidence.sh
