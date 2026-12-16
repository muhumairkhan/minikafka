use tokio::{
    io::{AsyncBufReadExt, BufReader}, net::TcpListener, sync::{broadcast::{self, error::RecvError}, mpsc},
};

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let (msg_tx, mut msg_rcv) = mpsc::channel::<String>(100);

    let listener_spawn = tokio::spawn(async move {
        loop {
            match msg_rcv.recv().await {
                Some(msg) => {
                    println!("{msg}");
                }
                None => {
                    println!("Msg not received");
                }
            }
        }
    });

    let tcp = TcpListener::bind("127.0.0.1:9091").await.unwrap();

    println!("Server listening on: 127.0.0.1:9091");

    loop {
        let tx = msg_tx.clone();
        let (stream, socket_addr) = tcp.accept().await.unwrap();

        tokio::spawn(async move {
            let (read_half, write_half) = stream.into_split();
            let mut lines = BufReader::new(read_half).lines();

            match lines.next_line().await.unwrap() {
                Some(msg) => {
                    tx.send(format!("Msg: {msg}")).await.unwrap();
                }
                None => {}
            }
        });
    }
}
