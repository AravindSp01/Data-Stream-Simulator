# DataSim shortcuts. Run `make pull` once while online; everything after works offline.
.PHONY: pull build up down logs dev-backend dev-frontend smoke clean

pull:            ## fetch service images and build the app image
	docker compose pull kafka postgres schema-registry kafka-ui adminer
	docker compose build --pull

build:
	docker compose build

up:              ## start app + Kafka + PostgreSQL, UI on http://localhost:8080
	docker compose up -d --build
	@echo "DataSim is starting: open http://localhost:8080"

down:
	docker compose down

logs:
	docker compose logs -f app

dev-backend:     ## run the engine locally (needs Rust 1.85+ and python3)
	cd backend && DATASIM_DATA_DIR=../data DATASIM_TEMPLATES_DIR=./templates cargo run --release

dev-frontend:    ## Vite dev server on http://localhost:5173 (proxies /api to :8080)
	cd frontend && npm install && npm run dev

smoke:           ## run every template once against a running server
	python3 tools/smoke_test.py

clean:           ## stop everything and delete generated data and volumes
	docker compose down -v
	rm -rf data
