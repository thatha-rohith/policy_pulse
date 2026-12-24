.PHONY: install run test serve sync docker clean

install:
	python3 -m pip install --prefer-binary -e .

run:
	PYTHONPATH=src python3 -m pipeline run-all

serve:
	PYTHONPATH=src python3 -m pipeline serve --port 8080

sync:
	PYTHONPATH=src python3 -m pipeline live-sync

test:
	PYTHONPATH=src pytest -v

docker:
	docker compose up --build

clean:
	rm -rf data/db/policies.sqlite reports/benchmarking_dashboard.html reports/audit_leads.csv
