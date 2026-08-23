use iced::widget::{button, column, container, row, scrollable, slider, text, text_input};
use iced::{executor, time, Application, Command, Element, Length, Settings, Theme};
use rodio::{Decoder, OutputStream, Sink};
use std::fs::{self, File};
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{self, Sender};
use std::thread;
use std::time::Duration;
use tokio::process::Command as TokioCommand;

// ==========================================
// 1. MESSAGES & STATE
// ==========================================
#[derive(Debug, Clone)]
pub enum Message {
    UrlChanged(String),
    DownloadPressed,
    DownloadFinished(Result<String, String>),
    PlaySong(PathBuf),
    TogglePlayback,
    Seek(f32),
    Tick,
}

pub struct Mp3PlayerApp {
    download_url: String,
    download_status: String,
    is_downloading: bool,
    music_dir: PathBuf,
    songs: Vec<PathBuf>,
    
    // Audio backend communication
    audio_tx: Sender<AudioCommand>,
    
    // Playback state for GUI
    current_song: Option<String>,
    is_playing: bool,
    progress_secs: f32,
    total_duration_secs: f32,
}

// ==========================================
// 2. AUDIO BACKGROUND THREAD
// ==========================================
// We run audio on a separate thread so rodio doesn't block the Iced GUI.
pub enum AudioCommand {
    Play(PathBuf),
    Pause,
    Resume,
    Seek(Duration),
}

fn spawn_audio_thread() -> Sender<AudioCommand> {
    let (tx, rx) = mpsc::channel::<AudioCommand>();
    
    thread::spawn(move || {
        // Initialize audio output
        let (_stream, stream_handle) = OutputStream::try_default().unwrap();
        let mut sink = Sink::try_new(&stream_handle).unwrap();

        for cmd in rx.iter() {
            match cmd {
                AudioCommand::Play(path) => {
                    sink.stop(); // Clear previous song
                    sink = Sink::try_new(&stream_handle).unwrap(); 
                    if let Ok(file) = File::open(path) {
                        if let Ok(source) = Decoder::new(BufReader::new(file)) {
                            sink.append(source);
                            sink.play();
                        }
                    }
                }
                AudioCommand::Pause => sink.pause(),
                AudioCommand::Resume => sink.play(),
                AudioCommand::Seek(duration) => {
                    // try_seek works for standard mp3s on rodio 0.19
                    let _ = sink.try_seek(duration); 
                }
            }
        }
    });
    tx
}

// ==========================================
// 3. ASYNC DOWNLOADER
// ==========================================
async fn download_youtube(url: String, output_dir: PathBuf) -> Result<String, String> {
    let output_template = output_dir.join("%(title)s.%(ext)s");
    
    // Spawns: yt-dlp -x --audio-format mp3 -o "./music/%(title)s.%(ext)s" <URL>
    let output = TokioCommand::new("yt-dlp")
        .arg("-x")
        .arg("--audio-format")
        .arg("mp3")
        .arg("-o")
        .arg(output_template.to_str().unwrap())
        .arg(&url)
        .output()
        .await
        .map_err(|e| format!("Failed to start yt-dlp: {}", e))?;

    if output.status.success() {
        Ok("Download complete!".into())
    } else {
        Err(String::from_utf8_lossy(&output.stderr).to_string())
    }
}

// Helper to scan directory for MP3s
fn scan_directory(dir: &Path) -> Vec<PathBuf> {
    let mut songs = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.path().extension().and_then(|s| s.to_str()) == Some("mp3") {
                songs.push(entry.path());
            }
        }
    }
    songs
}

// ==========================================
// 4. ICED APPLICATION IMPLEMENTATION
// ==========================================
impl Application for Mp3PlayerApp {
    type Executor = executor::Default;
    type Message = Message;
    type Theme = Theme;
    type Flags = ();

    fn new(_flags: ()) -> (Self, Command<Message>) {
        let music_dir = PathBuf::from("./music");
        fs::create_dir_all(&music_dir).unwrap_or_default(); // Ensure dir exists

        let app = Mp3PlayerApp {
            download_url: String::new(),
            download_status: "Ready".into(),
            is_downloading: false,
            songs: scan_directory(&music_dir),
            music_dir,
            audio_tx: spawn_audio_thread(),
            current_song: None,
            is_playing: false,
            progress_secs: 0.0,
            total_duration_secs: 100.0,
        };
        (app, Command::none())
    }

    fn title(&self) -> String {
        "Rust YouTube MP3 Player".into()
    }

    fn update(&mut self, message: Message) -> Command<Message> {
        match message {
            Message::UrlChanged(url) => {
                self.download_url = url;
                Command::none()
            }
            Message::DownloadPressed => {
                if !self.download_url.is_empty() && !self.is_downloading {
                    self.is_downloading = true;
                    self.download_status = "Downloading & Converting...".into();
                    
                    // Trigger async download task
                    return Command::perform(
                        download_youtube(self.download_url.clone(), self.music_dir.clone()),
                        Message::DownloadFinished,
                    );
                }
                Command::none()
            }
            Message::DownloadFinished(result) => {
                self.is_downloading = false;
                match result {
                    Ok(msg) => {
                        self.download_status = msg;
                        self.download_url.clear();
                        self.songs = scan_directory(&self.music_dir); // Refresh library
                    }
                    Err(e) => self.download_status = format!("Error: {}", e),
                }
                Command::none()
            }
            Message::PlaySong(path) => {
                // Get accurate duration for the slider
                if let Ok(duration) = mp3_duration::from_path(&path) {
                    self.total_duration_secs = duration.as_secs_f32();
                }
                
                self.current_song = Some(path.file_name().unwrap().to_string_lossy().to_string());
                self.progress_secs = 0.0;
                self.is_playing = true;
                
                let _ = self.audio_tx.send(AudioCommand::Play(path));
                Command::none()
            }
            Message::TogglePlayback => {
                if self.current_song.is_some() {
                    self.is_playing = !self.is_playing;
                    let cmd = if self.is_playing { AudioCommand::Resume } else { AudioCommand::Pause };
                    let _ = self.audio_tx.send(cmd);
                }
                Command::none()
            }
            Message::Seek(seconds) => {
                self.progress_secs = seconds;
                let _ = self.audio_tx.send(AudioCommand::Seek(Duration::from_secs_f32(seconds)));
                Command::none()
            }
            Message::Tick => {
                // Progress the slider automatically if playing
                if self.is_playing && self.progress_secs < self.total_duration_secs {
                    self.progress_secs += 1.0; 
                }
                Command::none()
            }
        }
    }

    fn subscription(&self) -> iced::Subscription<Message> {
        // Ticks every second to update the progress slider
        if self.is_playing {
            time::every(Duration::from_secs(1)).map(|_| Message::Tick)
        } else {
            iced::Subscription::none()
        }
    }

    fn view(&self) -> Element<Message> {
        // 1. Top Downloader Section
        let url_input = text_input("Paste YouTube URL here...", &self.download_url)
            .on_input(Message::UrlChanged)
            .padding(10);
            
        let download_btn = button(if self.is_downloading { "Working..." } else { "Download MP3" })
            .on_press(Message::DownloadPressed)
            .padding(10);
            
        let top_section = column![
            row![url_input, download_btn].spacing(10),
            text(&self.download_status).size(14),
        ].spacing(10);

        // 2. Music Library Section
        let mut song_list = column![text("Local Library").size(24)].spacing(10);
        for song in &self.songs {
            let name = song.file_name().unwrap_or_default().to_string_lossy().to_string();
            song_list = song_list.push(
                row![
                    button("Play").on_press(Message::PlaySong(song.clone())),
                    text(name).width(Length::Fill),
                ].spacing(10).align_items(iced::Alignment::Center)
            );
        }

        // 3. Player Controls Section
        let play_text = if self.is_playing { "Pause" } else { "Play" };
        let current_track = text(self.current_song.as_deref().unwrap_or("No song playing"));
        
        let controls = column![
            current_track,
            row![
                button(play_text).on_press(Message::TogglePlayback),
                slider(0.0..=self.total_duration_secs, self.progress_secs, Message::Seek)
            ].spacing(15).align_items(iced::Alignment::Center)
        ].spacing(10);

        // Assemble layout
        let layout = column![
            top_section,
            scrollable(song_list).height(Length::Fill), // Library expands to fill space
            controls
        ]
        .spacing(20)
        .padding(20);

        container(layout)
            .width(Length::Fill)
            .height(Length::Fill)
            .into()
    }
}

pub fn main() -> iced::Result {
    Mp3PlayerApp::run(Settings {
        window: iced::window::Settings {
            size: iced::Size::new(600.0, 700.0),
            ..Default::default()
        },
        ..Settings::default()
    })
}
