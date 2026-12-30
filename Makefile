# Day-to-day commands. Everything runs in docker except the generator.

.PHONY: up down reset ps logs psql changes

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
