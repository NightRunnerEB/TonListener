docker-up:
	docker compose -f docker/docker-compose.yml up rabbitmq mongo -d 

listener-up:
	RUST_LOG=debug,tonlib=error cargo run --release -p photon-module -- --listen  ./transmitter-module/doc/listener-config.yml

build-listener:
	cd extensions/ton/ && cargo build --release

setup-mac:
	brew install pkg-config
	brew install libsecp256k1
	brew install secp256k1

qa-transmitter-send-hash-msg:
	./transmitter-module/qa/send-hash-msg.sh

qa-transmitter-send-blocks-msg:
	./transmitter-module/qa/send-blocks-msg.sh

# make qa-transmitter-send-blocks-msg-params CMD="ReadBlocks" CHAIN_ID="100004503599627370496" BLOCK="45094150-45094207"
qa-transmitter-send-blocks-msg-params:
	docker exec -it rabbitmq bash -c "rabbitmqadmin publish exchange=entangle routing_key=service_queue \
		payload='{\"command\": \"$(CMD)\", \"chain_id\": \"$(CHAIN_ID)\", \"block_number\": $(BLOCK)}'"

# make qa-transmitter-send-hash-msg-params CMD="ReadTx" CHAIN_ID="100004503599627370496" HASH="IiSv9PLNSd9VKa8emlKGr26ZRKiTWbdXF7OSmhELE+I="
qa-transmitter-send-hash-msg-params:
	docker exec -it rabbitmq bash -c "rabbitmqadmin publish exchange=entangle routing_key=service_queue \
		payload='{\"command\": \"$(CMD)\", \"chain_id\": \"$(CHAIN_ID)\", \"tx_hash\": $(HASH)}'"