SERVICE_NAME="hello-rust"

clean:
	cargo clean

build:
	cargo build --release

run:
	cargo run

build-run: build
	./target/release/hello-rust
