use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio::time::{sleep, Duration, Instant};

// ──────────────────────────────────────────────
// Exercice 1 — Télécharger 5 URLs en parallèle
// ──────────────────────────────────────────────

// Chaque appel à fetch() est une Future (lazy, ne fait rien tant qu'on ne l'await pas)
// tokio::join! les lance toutes en même temps sur le même thread.
async fn fetch(url: &str) -> Result<String, reqwest::Error> {
    let response = reqwest::get(url).await?;
    let status = response.status();
    let size = response.text().await?.len();
    Ok(format!("{status} — {size} octets"))
}

async fn exercice1() {
    println!("--- Exercice 1 : Téléchargement parallèle ---\n");

    let urls = [
        "https://httpbin.org/get",
        "https://httpbin.org/ip",
        "https://httpbin.org/user-agent",
        "https://httpbin.org/headers",
        "https://httpbin.org/delay/1",
    ];

    let start = Instant::now();

    // tokio::join! lance les 5 futures en concurrence
    // Durée totale ≈ la plus lente (pas la somme)
    let (r1, r2, r3, r4, r5) = tokio::join!(
        fetch(urls[0]),
        fetch(urls[1]),
        fetch(urls[2]),
        fetch(urls[3]),
        fetch(urls[4]),
    );

    let results = [r1, r2, r3, r4, r5];
    for (url, result) in urls.iter().zip(results.iter()) {
        match result {
            Ok(info) => println!("  {url} → {info}"),
            Err(e) => println!("  {url} → Erreur : {e}"),
        }
    }

    println!("\n  Durée totale : {:?}", start.elapsed());
}

// ──────────────────────────────────────────────
// Exercice 2 — Rate limiter avec Semaphore
// ──────────────────────────────────────────────

// Le Semaphore limite le nombre de tâches simultanées
// Ici : max 2 requêtes en même temps, même si on en lance 6
async fn limited_task(id: u32, sem: Arc<Semaphore>) {
    // acquire() attend qu'un permit soit dispo (bloque si le max est atteint)
    let _permit = sem.acquire().await.unwrap();
    // Le permit est tenu tant que _permit existe (RAII, comme un MutexGuard)
    println!("  [Tâche {id}] Démarrée");
    sleep(Duration::from_secs(1)).await; // simule du travail
    println!("  [Tâche {id}] Terminée");
    // _permit est droppé ici → libère le permit pour une autre tâche
}

async fn exercice2() {
    println!("\n--- Exercice 2 : Rate limiter (max 2 simultanées) ---\n");

    let semaphore = Arc::new(Semaphore::new(2)); // max 2 en parallèle
    let mut handles = vec![];

    let start = Instant::now();

    for i in 0..6 {
        let sem = Arc::clone(&semaphore);
        // tokio::spawn lance la tâche en background (peut tourner sur un autre thread)
        handles.push(tokio::spawn(limited_task(i, sem)));
    }

    for h in handles {
        h.await.unwrap();
    }

    // 6 tâches de 1s, par groupes de 2 → ~3s total
    println!("\n  Durée totale : {:?}", start.elapsed());
}

// ──────────────────────────────────────────────
// Exercice 3 — Serveur TCP simple
// ──────────────────────────────────────────────

async fn exercice3() {
    println!("\n--- Exercice 3 : Serveur TCP ---\n");

    // Bind sur le port 7878
    let listener = TcpListener::bind("127.0.0.1:7878").await.unwrap();
    println!("  Serveur en écoute sur 127.0.0.1:7878");
    println!("  (Test : dans un autre terminal, tapez 'nc 127.0.0.1 7878')");
    println!("  Le serveur accepte 3 connexions puis s'arrête.\n");

    for i in 0..3 {
        // accept() attend une connexion entrante (async, ne bloque pas le thread)
        let (mut socket, addr) = listener.accept().await.unwrap();
        println!("  Connexion #{} depuis {addr}", i + 1);

        // Chaque connexion est gérée dans une tâche séparée
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];

            // Envoie un message de bienvenue
            let welcome = format!("Bienvenue ! Tu es la connexion #{}.\n", i + 1);
            let _ = socket.write_all(welcome.as_bytes()).await;

            // Lit ce que le client envoie (écho)
            loop {
                match socket.read(&mut buf).await {
                    Ok(0) => break, // connexion fermée
                    Ok(n) => {
                        let msg = String::from_utf8_lossy(&buf[..n]);
                        println!("  [{addr}] Reçu : {}", msg.trim());
                        // Renvoie le message (écho)
                        let _ = socket.write_all(&buf[..n]).await;
                    }
                    Err(_) => break,
                }
            }
            println!("  [{addr}] Déconnecté");
        });
    }
}

#[tokio::main]
async fn main() {
    exercice1().await;
    exercice2().await;

    // L'exercice 3 lance un serveur qui écoute — décommenter pour tester
    // exercice3().await;
}
