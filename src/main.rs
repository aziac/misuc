use iced::widget::{button, column, container, image, progress_bar, row, scrollable, slider, text, text_input};
use iced::{executor, time, Application, Command, Element, Length, Settings, Theme};
use id3::Tag;
use rodio::{Decoder, OutputStream, Sink};
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

// ==========================================
// 1. MESSAGES & STATE
// ==========================================
#[derive(Debug, Clone)]
pub enum Message {
    UrlChanged(String),
    DownloadPressed,
    PlaySong(PathBuf),
    TogglePlayback,
    Seek(f32),
    Tick, // Now fires 10 times a second for smooth UI
}

pub struct DownloadItem {
    pub title: String,
    pub progress: f32, // 0.0 to 100.0
}

// Background thread sends these to the main UI
pub enum DownloadUpdate {
    Started(Vec<String>),
    Progress(usize, f32),
    Finished,
    Error(String),
}

pub struct Mp3PlayerApp {
    download_url: String,
    download_status: String,
    is_downloading: bool,
    music_dir: PathBuf,
    songs: Vec<PathBuf>,
    
    audio_tx: Sender<AudioCommand>,
    
    // Download queue state
    download_queue: Vec<DownloadItem>,
    dl_tx: Sender<DownloadUpdate>,
    dl_rx: Arc<Mutex<Receiver<DownloadUpdate>>>,
    
    current_song: Option<String>,
    is_playing: bool,
    progress_secs: f32,
    total_duration_secs: f32,
    cover_art: Option<image::Handle>,
}

// ==========================================
// 2. AUDIO BACKGROUND THREAD
// ==========================================
pub enum AudioCommand {
    Play(PathBuf),
    Pause,
    Resume,
    Seek(Duration),
}

fn spawn_audio_thread() -> Sender<AudioCommand> {
    let (tx, rx) = mpsc::channel::<AudioCommand>();
    thread::spawn(move || {
        let (_stream, stream_handle) = OutputStream::try_default().unwrap();
        let mut sink = Sink::try_new(&stream_handle).unwrap();
        for cmd in rx.iter() {
            match cmd {
                AudioCommand::Play(path) => {
                    sink.stop(); 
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
                AudioCommand::Seek(duration) => { let _ = sink.try_seek(duration); }
            }
        }
    });
    tx
}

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
// 3. ICED APPLICATION IMPLEMENTATION
// ==========================================
impl Application for Mp3PlayerApp {
    type Executor = executor::Default;
    type Message = Message;
    type Theme = Theme;
    type Flags = ();

    fn new(_flags: ()) -> (Self, Command<Message>) {
        let music_dir = PathBuf::from("./music");
        fs::create_dir_all(&music_dir).unwrap_or_default(); 

        let (dl_tx, dl_rx) = mpsc::channel();

        let app = Mp3PlayerApp {
            download_url: String::new(),
            download_status: "Ready".into(),
            is_downloading: false,
            songs: scan_directory(&music_dir),
            music_dir,
            audio_tx: spawn_audio_thread(),
            download_queue: Vec::new(),
            dl_tx,
            dl_rx: Arc::new(Mutex::new(dl_rx)),
            current_song: None,
            is_playing: false,
            progress_secs: 0.0,
            total_duration_secs: 100.0,
            cover_art: None,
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
                    self.download_status = "Fetching playlist info...".into();
                    self.download_queue.clear();
                    
                    let url = self.download_url.clone();
                    let dir = self.music_dir.clone();
                    let tx = self.dl_tx.clone();
                    
                    // Spawn standard OS thread for processing stdout stream
                    thread::spawn(move || {
                        // Phase 1: Rapidly fetch titles only
                        let out = StdCommand::new("yt-dlp")
                            .arg("--flat-playlist").arg("-q")
                            .arg("--print").arg("%(title)s")
                            .arg(&url).output();
                            
                        let mut titles = vec![];
                        if let Ok(o) = out {
                            if o.status.success() {
                                let stdout = String::from_utf8_lossy(&o.stdout);
                                for line in stdout.lines() {
                                    if !line.trim().is_empty() { titles.push(line.trim().to_string()); }
                                }
                            }
                        }
                        if titles.is_empty() { titles.push("Unknown Track".to_string()); }
                        let _ = tx.send(DownloadUpdate::Started(titles));
                        
                        // Phase 2: Start actual download
                        let out_tmpl = dir.join("%(title)s.%(ext)s");
                        if let Ok(mut child) = StdCommand::new("yt-dlp")
                            .arg("-x").arg("--audio-format").arg("mp3")
                            .arg("--yes-playlist").arg("--add-metadata").arg("--embed-thumbnail")
                            .arg("--newline").arg("--no-colors")
                            .arg("-o").arg(out_tmpl.to_str().unwrap())
                            .arg(&url)
                            .stdout(Stdio::piped()).spawn() 
                        {
                            let stdout = child.stdout.take().unwrap();
                            let reader = BufReader::new(stdout);
                            let mut current_idx = 0;
                            
                            // Parse yt-dlp output streams line-by-line in real time
                            for line in reader.lines().flatten() {
                                // Track playlist position ("Downloading item 1 of 5")
                                if line.contains("Downloading item") || line.contains("Downloading video") {
                                    let parts: Vec<&str> = line.split_whitespace().collect();
                                    if let Some(pos) = parts.iter().position(|&p| p == "of") {
                                        if pos > 0 {
                                            if let Ok(num) = parts[pos - 1].parse::<usize>() {
                                                current_idx = num.saturating_sub(1);
                                            }
                                        }
                                    }
                                }
                                
                                // Extract percentage ("[download]  25.0% of...")
                                if line.starts_with("[download]") && line.contains("%") {
                                    if let Some(pct_str) = line.split('%').next() {
                                        if let Some(num_str) = pct_str.split_whitespace().last() {
                                            if let Ok(pct) = num_str.parse::<f32>() {
                                                let _ = tx.send(DownloadUpdate::Progress(current_idx, pct));
                                            }
                                        }
                                    }
                                }
                            }
                            let _ = child.wait();
                            let _ = tx.send(DownloadUpdate::Finished);
                        } else {
                            let _ = tx.send(DownloadUpdate::Error("Failed to start yt-dlp process".into()));
                        }
                    });
                }
                self.download_url.clear();
                Command::none()
            }
            Message::PlaySong(path) => {
                if let Ok(duration) = mp3_duration::from_path(&path) {
                    self.total_duration_secs = duration.as_secs_f32();
                }
                
                self.cover_art = None; 
                if let Ok(tag) = Tag::read_from_path(&path) {
                    if let Some(pic) = tag.pictures().next() {
                        self.cover_art = Some(image::Handle::from_memory(pic.data.clone()));
                    }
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
                // 1. Progress slider for audio (0.1s increments because Tick runs 10x a second)
                if self.is_playing && self.progress_secs < self.total_duration_secs {
                    self.progress_secs += 0.1; 
                }
                
                // 2. Poll download thread for progress updates
                if let Ok(rx) = self.dl_rx.lock() {
                    while let Ok(update) = rx.try_recv() {
                        match update {
                            DownloadUpdate::Started(titles) => {
                                self.download_queue = titles.into_iter().map(|t| DownloadItem { title: t, progress: 0.0 }).collect();
                                self.download_status = "Downloading...".into();
                            }
                            DownloadUpdate::Progress(idx, pct) => {
                                if idx < self.download_queue.len() {
                                    self.download_queue[idx].progress = pct;
                                }
                            }
                            DownloadUpdate::Finished => {
                                self.is_downloading = false;
                                self.download_status = "All downloads complete!".into();
                                for item in &mut self.download_queue { item.progress = 100.0; } // Ensure all display full
                                self.songs = scan_directory(&self.music_dir); // Refresh library
                            }
                            DownloadUpdate::Error(e) => {
                                self.is_downloading = false;
                                self.download_status = format!("Error: {}", e);
                            }
                        }
                    }
                }
                Command::none()
            }
        }
    }

    fn subscription(&self) -> iced::Subscription<Message> {
        // Runs at 10 ticks a second so progress bars and sliders update smoothly
        if self.is_playing || self.is_downloading {
            time::every(Duration::from_millis(100)).map(|_| Message::Tick)
        } else {
            iced::Subscription::none()
        }
    }

    fn view(&self) -> Element<Message> {
        let url_input = text_input("Paste YouTube Video or Playlist URL...", &self.download_url)
            .on_input(Message::UrlChanged)
            .padding(10);
            
        let download_btn = button(if self.is_downloading { "Working..." } else { "Download MP3" })
            .on_press(Message::DownloadPressed)
            .padding(10);
            
        let top_section = column![
            row![url_input, download_btn].spacing(10),
            text(&self.download_status).size(14),
        ].spacing(10);

        // -- LEFT: Library --
        let mut song_list = column![text("Local Library").size(20)].spacing(10);
        for song in &self.songs {
            let name = song.file_name().unwrap_or_default().to_string_lossy().to_string();
            song_list = song_list.push(
                row![
                    button("Play").on_press(Message::PlaySong(song.clone())),
                    text(name).width(Length::Fill),
                ].spacing(10).align_items(iced::Alignment::Center)
            );
        }
        let library_scroll = scrollable(song_list).height(Length::FillPortion(1));

        // -- RIGHT: Download Queue --
        let mut queue_list = column![text("Download Queue").size(20)].spacing(10);
        if self.download_queue.is_empty() {
            queue_list = queue_list.push(text("No active downloads."));
        } else {
            for item in &self.download_queue {
                queue_list = queue_list.push(
                    column![
                        text(&item.title),
                        progress_bar(0.0..=100.0, item.progress)
                    ].spacing(5)
                );
            }
        }
        let queue_scroll = scrollable(queue_list).height(Length::FillPortion(1));
        
        // Put Library and Queue side by side
        let middle_section = row![
            library_scroll.width(Length::FillPortion(1)),
            queue_scroll.width(Length::FillPortion(1))
        ].spacing(20);

        // -- BOTTOM: Player Controls --
        let play_text = if self.is_playing { "Pause" } else { "Play" };
        let current_track = text(self.current_song.as_deref().unwrap_or("No song playing"))
            .size(20)
            .horizontal_alignment(iced::alignment::Horizontal::Center);
        
        let mut center_content = column![].align_items(iced::Alignment::Center).spacing(15);
        
        if let Some(art) = &self.cover_art {
            center_content = center_content.push(
                image(art.clone())
                    .width(Length::Fixed(250.0))
                    .height(Length::Fixed(250.0))
            );
        }
        
        let slider_row = row![
            text(format!("{:.0}s", self.progress_secs)),
            slider(0.0..=self.total_duration_secs, self.progress_secs, Message::Seek)
                .width(Length::Fill),
            text(format!("{:.0}s", self.total_duration_secs)),
        ].spacing(15).align_items(iced::Alignment::Center);

        center_content = center_content
            .push(current_track)
            .push(button(play_text).on_press(Message::TogglePlayback))
            .push(slider_row);

        // Assemble layout
        let layout = column![
            top_section,
            middle_section,
            center_content 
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
            size: iced::Size::new(800.0, 900.0), // Widened window for side-by-side library & queue
            ..Default::default()
        },
        ..Settings::default()
    })
}
