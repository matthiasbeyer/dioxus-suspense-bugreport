use dioxus::{fullstack::Streaming, prelude::*};
use dioxus::{logger::tracing, prelude::*};

fn main() {
    dioxus::LaunchBuilder::new().launch(App);
}

// Never returns on purpose
#[server]
pub async fn wait_until_instance_loaded() -> Result<u8> {
    tracing::info!("Waiting forever...");
    futures::future::pending::<()>().await;
    Ok(42)
}

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct Percentage {
    pub percentage: u8,
}

#[server]
pub async fn loading_state()
-> Result<Streaming<Percentage, dioxus_fullstack::JsonEncoding>, ServerFnError> {
    let (tx, rx) = tokio::sync::mpsc::channel(1);

    tokio::spawn(async move {
        let mut percentage = 0;
        loop {
            tracing::info!(?percentage, "Sending percentage");
            if tx.send(Percentage { percentage }).await.is_err() {
                break;
            }

            percentage += 10;

            if percentage > 100 {
                break;
            }

            tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
        }

        tracing::info!("Finished sending percentage");
    });

    Ok(Streaming::new(tokio_stream::wrappers::ReceiverStream::new(
        rx,
    )))
}

#[component]
pub fn App() -> Element {
    rsx! {
        SuspenseBoundary {
            fallback: move |_| rsx! { Loading { } },
            Loaded {}
        }
    }
}

#[component]
fn Loading() -> Element {
    let mut progress_percent = use_signal(|| String::from("0"));

    use_future(move || async move {
        tracing::info!("Calling loading_state()");
        if let Ok(mut stream) = loading_state().await {
            tracing::info!("Processing stream");

            while let Some(state) = stream.next().await {
                let percentage = match state {
                    Ok(Percentage { percentage }) => percentage,
                    Err(error) => {
                        tracing::info!(?error, "Failed to get percentage");
                        break;
                    }
                };
                tracing::info!(?state, "Setting percentage");
                progress_percent.set(percentage.to_string());
            }

            tracing::info!("Finished processing stream");
        } else {
            tracing::info!("No loading stream received");
        }
    });

    rsx! {
        div {
            class: "flex h-screen justify-center items-center bg-blue-200",

            div {
                class: "text-center m-auto",

                div {
                    class: "radial-progress",
                    style: "--value:{progress_percent};",
                    "aria-valuenow": "{progress_percent}",
                    role: "progressbar",

                    "{progress_percent} %"
                }

                h1 { "Loading {progress_percent}" }
            }
        }
    }
}

#[component]
fn Loaded() -> Element {
    let loaded = use_resource(move || async move {
        let r = wait_until_instance_loaded().await;
        r.unwrap().to_string()
    })
    .suspend()?;

    rsx! {
        h1 { "Loaded {loaded}" }
    }
}
