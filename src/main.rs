#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use whatsapp_rust::prelude::*;
use whatsapp_rust::store::SqliteStore;
use tauri::Emitter;

#[tauri::command]
async fn start_whatsapp_bot(window: tauri::Window) -> Result<(), String> {

    let store = SqliteStore::new("session.db").await.map_err(|e| e.to_string())?;

    let bot = Bot::builder()
        .with_backend(store)
        .on_qr_code(move |code, _| {
            let window = window.clone();
            async move {

                println!("Sending QR to UI: {}", code);
                let _ = window.emit("qr-code", code);
            }
        })
        .build()
        .await
        .map_err(|e| e.to_string())?;

    tokio::spawn(async move {
        if let Err(e) = bot.run().await {
            eprintln!("Bot error: {}", e);
        }
    });

    Ok(())
}

fn main() {
    tauri::Builder::default()
        .invoke_handler(tauri::generate_handler![start_whatsapp_bot])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
