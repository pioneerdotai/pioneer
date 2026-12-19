//! Native, inline playback of short, verified speech artifacts.
use crate::{assets::PioneerIconName, media_file::media_icon_button};
use anyhow::{Context as _, Result, ensure};
use cpal::{
    FromSample, SampleFormat, SizedSample,
    traits::{DeviceTrait, HostTrait, StreamTrait},
};
use gpui_kit::{
    component::{IconName, button::Button, theme::ActiveTheme},
    prelude::*,
    *,
};
use std::{
    cell::Cell,
    fs::File,
    io::Read,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use symphonia::core::{
    formats::{FormatReader, TrackType, probe::Hint},
    io::{MediaSourceStream, ReadOnlySource},
};

const BAR_WIDTH: f32 = 2.;
const BAR_GAP: f32 = 2.;
const TABULAR_FIGURES: FontFeatureTag = FontFeatureTag::expect_valid(*b"tnum");

fn bar_count(width: f32) -> usize {
    ((width + BAR_GAP) / (BAR_WIDTH + BAR_GAP)).floor() as usize
}

fn peak_at(samples: &[f32], index: usize, bins: usize) -> f32 {
    let start = index * samples.len() / bins;
    let end = (index + 1) * samples.len() / bins;
    samples[start..end.max(start + 1)]
        .iter()
        .fold(0f32, |peak, s| peak.max(s.abs()))
}

pub(crate) struct Clip {
    samples: Arc<[f32]>,
    rate: u32,
    peaks: Arc<[f32]>,
}

fn open_audio(
    reader: impl Read + Send + Sync + 'static,
) -> symphonia::core::errors::Result<Box<dyn FormatReader>> {
    // Decode once from start to finish. Playback seeks and duration use the decoded
    // samples, so the MP3 reader doesn't need to scan ahead to estimate the bitrate.
    let source = MediaSourceStream::new(Box::new(ReadOnlySource::new(reader)), Default::default());
    symphonia::default::get_probe().probe(
        &Hint::new(),
        source,
        Default::default(),
        Default::default(),
    )
}

impl Clip {
    // Decode off the UI thread. Limit decoded samples separately from file bytes.
    pub(crate) fn decode(file: File) -> Result<Self> {
        let mut format = open_audio(file)?;
        let track = format
            .default_track(TrackType::Audio)
            .context("no audio track")?;
        let params = track
            .codec_params
            .as_ref()
            .and_then(|p| p.audio())
            .context("no audio codec")?;
        let mut decoder =
            symphonia::default::get_codecs().make_audio_decoder(params, &Default::default())?;
        let id = track.id;
        let mut samples = Vec::<f32>::new();
        let mut rate = 0;
        let mut frame = Vec::<f32>::new();
        while let Some(packet) = format.next_packet()? {
            if packet.track_id != id {
                continue;
            }
            let buf = decoder.decode(&packet)?;
            let channels = buf.spec().channels().count();
            ensure!((1..=2).contains(&channels) && (rate == 0 || rate == buf.spec().rate()));
            rate = buf.spec().rate();
            ensure!(
                (8000..=96000).contains(&rate)
                    && samples.len() + buf.samples_interleaved() / channels <= 16_000_000
            );
            frame.resize(buf.samples_interleaved(), 0.);
            buf.copy_to_slice_interleaved(&mut frame);
            ensure!(frame.iter().all(|sample| sample.is_finite()));
            samples.extend(
                frame
                    .chunks_exact(channels)
                    .map(|s| (s.iter().sum::<f32>() / channels as f32).clamp(-1., 1.)),
            );
        }
        ensure!(!samples.is_empty());
        // Keep a fine-grained envelope so resizing never rescans the decoded clip.
        let bins = samples.len().min(1024);
        let peaks = (0..bins).map(|i| peak_at(&samples, i, bins)).collect();
        Ok(Self {
            samples: samples.into(),
            rate,
            peaks,
        })
    }

    fn stream<T: SizedSample + FromSample<f32>>(
        &self,
        device: cpal::Device,
        config: cpal::StreamConfig,
        position: Arc<AtomicUsize>,
        failed: Arc<AtomicBool>,
    ) -> Result<cpal::Stream> {
        let frames = self.samples.clone();
        let increment = self.rate as f64 / config.sample_rate as f64;
        let channels = config.channels as usize;
        let mut cursor = position.load(Ordering::Relaxed) as f64;
        Ok(device.build_output_stream(
            config,
            move |data: &mut [T], _| {
                let start = position.load(Ordering::Relaxed);
                if start != cursor as usize {
                    cursor = start as f64;
                }
                for out in data.chunks_exact_mut(channels) {
                    let i = cursor as usize;
                    let sample = if let Some(&left) = frames.get(i) {
                        let right = frames.get(i + 1).copied().unwrap_or(left);
                        let value = left + (right - left) * cursor.fract() as f32;
                        cursor = (cursor + increment).min(frames.len() as f64);
                        value
                    } else {
                        0.
                    };
                    out.fill(T::from_sample(sample));
                }
                // A seek during this callback wins over the old playback position.
                let _ = position.compare_exchange(
                    start,
                    cursor as usize,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                );
            },
            move |err| {
                if !matches!(
                    err.kind(),
                    cpal::ErrorKind::Xrun | cpal::ErrorKind::RealtimeDenied
                ) {
                    failed.store(true, Ordering::Relaxed);
                }
            },
            None,
        )?)
    }
}

struct ActiveAudio(WeakEntity<AudioPlayer>);
impl Global for ActiveAudio {}

pub(crate) fn interrupt(cx: &mut App) {
    if let Some(active) = cx.try_global::<ActiveAudio>().and_then(|a| a.0.upgrade()) {
        active.update(cx, |player, cx| {
            player.pause();
            cx.notify();
        });
    }
}

pub(crate) struct AudioPlayer {
    clip: Clip,
    position: Arc<AtomicUsize>,
    failed: Arc<AtomicBool>,
    stream: Option<cpal::Stream>,
    refresh: Option<Task<()>>,
}

impl AudioPlayer {
    pub(crate) fn new(clip: Clip) -> Self {
        Self {
            clip,
            position: Default::default(),
            failed: Default::default(),
            stream: None,
            refresh: None,
        }
    }
    pub(crate) fn pause(&mut self) {
        self.stream = None;
        self.refresh = None;
    }
    fn play(&mut self, cx: &mut Context<Self>) -> Result<()> {
        if let Some(active) = cx.try_global::<ActiveAudio>().and_then(|a| a.0.upgrade())
            && active != cx.entity()
        {
            interrupt(cx);
        }
        if self.position.load(Ordering::Relaxed) >= self.clip.samples.len() {
            self.position.store(0, Ordering::Relaxed);
        }
        self.failed.store(false, Ordering::Relaxed);
        let device = cpal::default_host()
            .default_output_device()
            .context("missing audio output")?;
        let config = device.default_output_config()?;
        let stream = match config.sample_format() {
            SampleFormat::F32 => self.clip.stream::<f32>(
                device,
                config.into(),
                self.position.clone(),
                self.failed.clone(),
            ),
            SampleFormat::I16 => self.clip.stream::<i16>(
                device,
                config.into(),
                self.position.clone(),
                self.failed.clone(),
            ),
            SampleFormat::U16 => self.clip.stream::<u16>(
                device,
                config.into(),
                self.position.clone(),
                self.failed.clone(),
            ),
            SampleFormat::I32 => self.clip.stream::<i32>(
                device,
                config.into(),
                self.position.clone(),
                self.failed.clone(),
            ),
            _ => anyhow::bail!("unsupported output format"),
        }?;
        stream.play()?;
        self.stream = Some(stream);
        let active = ActiveAudio(cx.weak_entity());
        cx.set_global(active);
        self.refresh = Some(cx.spawn(async move |view, cx| {
            loop {
                cx.background_executor()
                    .timer(Duration::from_millis(100))
                    .await;
                if view
                    .update(cx, |view, cx| {
                        if view.failed.load(Ordering::Relaxed)
                            || view.position.load(Ordering::Relaxed) >= view.clip.samples.len()
                        {
                            view.stream = None;
                        }
                        cx.notify();
                        view.stream.is_some()
                    })
                    .ok()
                    != Some(true)
                {
                    break;
                }
            }
        }));
        Ok(())
    }
}

fn clock(seconds: usize) -> String {
    format!("{}:{:02}", seconds / 60, seconds % 60)
}

impl Render for AudioPlayer {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let playing = self.stream.is_some();
        let count = self.clip.samples.len();
        let pos = self.position.load(Ordering::Relaxed).min(count);
        let rate = self.clip.rate as usize;
        let duration = count / rate;
        let button = Button::new("speech-play").on_click(cx.listener(|player, _, _, cx| {
            cx.stop_propagation();
            if player.stream.is_some() {
                player.pause();
            } else if player.play(cx).is_err() {
                player.failed.store(true, Ordering::Relaxed);
            }
            cx.notify();
        }));
        let button = if playing {
            button
                .icon(PioneerIconName::Pause)
                .accessibility_label(t!("chat.speech.pause").to_string())
        } else {
            button
                .icon(IconName::Play)
                .accessibility_label(t!("chat.speech.play").to_string())
        };
        let peaks = self.clip.peaks.clone();
        let played = cx.theme().foreground;
        let remaining = cx.theme().muted_foreground.opacity(0.5);
        let wave_bounds = Rc::new(Cell::new(Bounds::<Pixels>::default()));
        let hitbox = wave_bounds.clone();
        let wave = div()
            .id("speech-seek")
            .flex_1()
            .min_w_0()
            .h_8()
            .cursor_pointer()
            .on_click(cx.listener(move |player, event: &ClickEvent, _, cx| {
                cx.stop_propagation();
                let bounds = hitbox.get();
                if bounds.size.width > px(0.) {
                    let fraction = (event.position().x - bounds.origin.x) / bounds.size.width;
                    let offset = (fraction.clamp(0., 1.) * count as f32) as usize;
                    player
                        .position
                        .store(offset.min(count - 1), Ordering::Relaxed);
                    cx.notify();
                }
            }))
            .child(
                canvas(
                    move |bounds, _, _| wave_bounds.set(bounds),
                    move |bounds, _, window, _| {
                        let width = f32::from(bounds.size.width);
                        let bars = bar_count(width);
                        let step = BAR_WIDTH + BAR_GAP;
                        let inset = (width - (bars as f32 * step - BAR_GAP)) / 2.;
                        for i in 0..bars {
                            let peak = peak_at(&peaks, i, bars);
                            let height = px(3. + peak.sqrt() * 27.);
                            let x = bounds.origin.x + px(inset + i as f32 * step);
                            let y = bounds.origin.y + (bounds.size.height - height) / 2.;
                            let rect = Bounds::new(point(x, y), size(px(BAR_WIDTH), height));
                            let tint = if i * count / bars < pos {
                                played
                            } else {
                                remaining
                            };
                            window.paint_quad(fill(rect, tint).corner_radii(px(BAR_WIDTH / 2.)));
                        }
                    },
                )
                .size_full(),
            );
        div()
            .size_full()
            .flex()
            .items_center()
            .gap_3()
            .px_4()
            .child(media_icon_button(button, cx).flex_none())
            .child(if self.failed.load(Ordering::Relaxed) {
                div()
                    .flex_1()
                    .min_w_0()
                    .text_xs()
                    .text_color(cx.theme().muted_foreground)
                    .child(t!("chat.speech.failed").to_string())
                    .into_any_element()
            } else {
                wave.into_any_element()
            })
            .child(
                div()
                    // Reserve both minute fields for the whole clip, including the 9:59 transition.
                    .w(rems(if duration >= 600 { 5.25 } else { 4.25 }))
                    .flex_none()
                    .whitespace_nowrap()
                    .text_right()
                    .text_xs()
                    .font_features(FontFeatures::new([(TABULAR_FIGURES, 1)]))
                    .text_color(cx.theme().muted_foreground)
                    .child(format!("{} / {}", clock(pos / rate), clock(duration))),
            )
    }
}

#[cfg(test)]
mod tests {
    use super::{bar_count, open_audio, peak_at};
    use std::io::Cursor;

    #[test]
    fn speech_mp3_reads_leading_id3_without_estimating_duration() {
        // A 44-byte ID3v2.4 tag with an encoder name, followed by MPEG-1 Layer III
        // frames with no Xing or VBRI duration header.
        let mut bytes = b"ID3\x04\0\0\0\0\0\x22TSSE\0\0\0\x06\0\0\x03voice".to_vec();
        bytes.resize(44, 0);
        for _ in 0..20 {
            bytes.extend_from_slice(&[0xff, 0xfb, 0x90, 0xc4]);
            bytes.resize(bytes.len() + 413, 0);
        }

        let mut format = open_audio(Cursor::new(bytes)).unwrap();
        assert!(format.metadata().current().is_some());
        assert_eq!(format.tracks()[0].num_frames, None);
        let mut packets = 0;
        while format.next_packet().unwrap().is_some() {
            packets += 1;
        }
        assert_eq!(packets, 20);
    }

    #[test]
    fn waveform_adds_bars_as_space_becomes_available() {
        assert_eq!(bar_count(0.), 0);
        assert_eq!(bar_count(2.), 1);
        assert_eq!(bar_count(5.), 1);
        assert_eq!(bar_count(6.), 2);
        assert_eq!(bar_count(408.), 102);
    }

    #[test]
    fn waveform_keeps_transients_and_the_last_sample_when_resized() {
        let peaks = [0.1, -0.7, 0.3, 0.2, 1.0];
        assert_eq!(peak_at(&peaks, 0, 2), 0.7);
        assert_eq!(peak_at(&peaks, 1, 2), 1.0);
        assert_eq!(peak_at(&[0.5], 9, 10), 0.5);
    }
}
