IMAGE=registry.strbagus.com/pingmon:v1.0.3
STACK=pingmon

build:
	docker build -t $(IMAGE) .
	docker push $(IMAGE)

deploy: build
	docker stack deploy -c docker-compose.yml $(STACK)

rm:
	docker stack rm $(STACK)
