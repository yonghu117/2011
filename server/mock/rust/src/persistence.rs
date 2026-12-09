use serde::{Serialize, de::DeserializeOwned};
use std::{fs, io::Write, path::{Path, PathBuf}};

pub fn load<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, String> {
    match fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map(Some).map_err(|e| format!("Cannot read local Mock data: {e}")),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(format!("Cannot read local Mock data: {e}")),
    }
}

pub fn save<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    if let Some(parent) = path.parent() { fs::create_dir_all(parent).map_err(|e| format!("Cannot create local Mock data directory: {e}"))?; }
    let temporary = PathBuf::from(format!("{}.{}.tmp", path.display(), uuid::Uuid::new_v4()));
    let result = (|| {
        let bytes = serde_json::to_vec(value).map_err(|e| e.to_string())?;
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        { use std::os::unix::fs::OpenOptionsExt; options.mode(0o600); }
        let mut file = options.open(&temporary).map_err(|e| e.to_string())?;
        file.write_all(&bytes).map_err(|e| e.to_string())?;
        drop(file);
        fs::rename(&temporary, path).map_err(|e| e.to_string())
    })();
    if let Err(e) = result {
        let _ = fs::remove_file(&temporary);
        return Err(format!("Cannot save local Mock data: {e}"));
    }
    Ok(())
}

pub fn ensure_game(path: &Path, game_id: &str) -> Result<(), String> {
    let marker = path.join("game-id.json");
    match load::<String>(&marker)? {
        Some(saved) if saved != game_id => Err("Local Mock data belongs to another game; choose a different data directory".into()),
        Some(_) => Ok(()),
        None => save(&marker, &game_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn saved_data_is_bound_to_the_game() {
        let dir = std::env::temp_dir().join(format!("room-mock-game-id-{}", uuid::Uuid::new_v4()));
        ensure_game(&dir, "first-game").unwrap();
        ensure_game(&dir, "first-game").unwrap();
        assert!(ensure_game(&dir, "second-game").unwrap_err().contains("belongs to another game"));
        fs::remove_dir_all(dir).unwrap();
    }
}
