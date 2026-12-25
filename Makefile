# The targets every t10 sub project has (the workspace's proposals/dev-loop.md).
# CI runs make ci.
# make test needs nothing running: the Postgres store's tests skip. make test-db
# needs make db-up, and runs them too.

TEST_DATABASE_URL ?= postgres://postgres:test@localhost:55432/test?sslmode=disable

.PHONY: build lint test ci test-db db-up db-down

build:
	cargo build --locked

lint:
	cargo fmt --check
	cargo clippy --all-targets --locked -- -D warnings

test:
	cargo test --locked

# The store's tests run twice: on SQLite, then on Postgres (TEST_STORE=postgres).
STORE_TESTS = --test leases --test copy --test sessions --test steering --test operations --test plugins --test tools --test grants --test mcp --test archive_outbox --test tenant_hooks

test-db:
	TEST_DATABASE_URL='$(TEST_DATABASE_URL)' cargo test --locked
	TEST_STORE=postgres TEST_DATABASE_URL='$(TEST_DATABASE_URL)' cargo test --locked $(STORE_TESTS)

# The throwaway Postgres every t10 repo's tests share: started here, or reused
# when another repo started it.
db-up:
	@docker start t10-test-pg >/dev/null 2>&1 || docker run -d --name t10-test-pg -e POSTGRES_PASSWORD=test -e POSTGRES_DB=test -p 55432:5432 postgres:17-alpine >/dev/null
	@until docker exec t10-test-pg pg_isready -h 127.0.0.1 -U postgres -q; do sleep 1; done

db-down:
	@docker rm -f t10-test-pg >/dev/null 2>&1 || true

ci: lint test-db
