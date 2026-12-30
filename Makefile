# Day-to-day commands. Everything runs in docker except the generator.

.PHONY: up down reset ps logs psql changes connector status topics peek verify

up:            ## start postgres, kafka and kafka connect
	docker compose up -d --wait

down:          ## stop everything, keep nothing
	docker compose down -v

reset: down up ## fresh database and empty topics

ps:
	docker compose ps

logs:
	docker compose logs -f --tail=100

psql:          ## shell into the source database
	docker compose exec postgres psql -U claims -d claims

changes:       ## one minute of inserts/updates/deletes against the source
	python generator/change_generator.py --duration 60 --rate 5

connector:     ## register (or update) the Debezium connector and wait for RUNNING
	bash connect/register.sh

status:        ## connector and task state
	curl -s http://localhost:8083/connectors/claims-source/status | python3 -m json.tool

topics:        ## the topics Debezium created
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

peek:          ## last few change events for claims
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
	  --topic cdc.claims_app.claims --from-beginning --max-messages 5 --property print.key=true

verify:        ## snapshot counts + a known insert/update/delete come through in order
	python scripts/verify_cdc.py
