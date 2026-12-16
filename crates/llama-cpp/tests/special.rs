/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! A text that spells special tokens, some of them only as text, against llama.cpp's own
//! tokenizer, over the chat models' vocabularies llama.cpp's source tree carries: BPE and
//! `SentencePiece` ones, with tokens that strip the white space beside them and without.

use std::collections::BTreeSet;
use std::path::PathBuf;

use llama_cpp::{Backend, Markup, Model, ModelParams, SpecialToken, Token, VOCABULARIES, Vocab};

/// Every chat model's vocabulary in llama.cpp's source tree, loaded, with its file's name.
fn vocabularies() -> Vec<(String, Model)> {
    let params = ModelParams::default().with_vocab_only(true);
    let mut files: Vec<PathBuf> = std::fs::read_dir(VOCABULARIES)
        .expect("llama.cpp's source tree has vocabularies")
        .map(|entry| entry.expect("the directory lists").path())
        .filter(|path| {
            path.extension()
                .is_some_and(|extension| extension == "gguf")
        })
        .collect();
    files.sort();
    files
        .into_iter()
        .map(|path| {
            let name = path
                .file_stem()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            let model = Model::load(Backend::get(), &path, &params)
                .unwrap_or_else(|e| panic!("{name} loads: {e}"));
            (name, model)
        })
        .filter(|(name, _)| !NO_CHAT.contains(&name.as_str()))
        .collect()
}

fn vocabulary(name: &str) -> Model {
    let path = PathBuf::from(VOCABULARIES).join(format!("{name}.gguf"));
    let params = ModelParams::default().with_vocab_only(true);
    Model::load(Backend::get(), &path, &params).expect("the vocabulary loads")
}

/// Reads no text, so no vocabulary's tests hold it, and Spice breaks a spelling with it.
/// The vocabularies of embedding models, which no chat is read with.
const NO_CHAT: [&str; 2] = ["ggml-vocab-bert-bge", "ggml-vocab-nomic-bert-moe"];

/// The markup of a chat in `vocab` whose template writes up to eight of the vocabulary's added
/// tokens, and the spelling of each of its tokens, read back so that one of two tokens with
/// the same spelling is left out.
fn markup(vocab: Vocab<'_>) -> (Markup, Vec<(Token, String)>) {
    let special = vocab.special_tokens();
    let template: Vec<_> = special
        .iter()
        .filter(|special| special.added && special.text.chars().count() > 1)
        .filter(|special| !special.text.trim().is_empty())
        .take(8)
        .map(|special| special.text.as_str())
        .collect();
    let template = template.join("{{ x }}");
    let markup = Markup::new(special.clone(), &[&template]).expect("the markup reads");
    let spellings = special
        .into_iter()
        .filter(|special| markup.spelled(&special.text).eq([special.text.as_str()]))
        .filter(|special| {
            vocab
                .tokenize(&special.text, false, true)
                .is_ok_and(|read| read == [special.token])
        })
        .map(|special| (special.token, special.text))
        .collect();
    (markup, spellings)
}

/// `text` with its spellings broken by `mark`.
fn broken(markup: &Markup, text: &str, mark: char) -> String {
    let mut out = String::new();
    let mut from = 0;
    for at in markup.breaks(text) {
        out.push_str(&text[from..at]);
        out.push(mark);
        from = at;
    }
    out.push_str(&text[from..]);
    out
}

/// The text `tokens` spell, the special ones among them included.
fn spelled(vocab: Vocab<'_>, tokens: &[Token]) -> String {
    let bytes: Vec<u8> = tokens
        .iter()
        .flat_map(|token| vocab.token_to_piece(*token, true))
        .collect();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// A deterministic generator, so a failing case can be replayed from its seed.
struct XorShift(u64);

impl XorShift {
    fn pick<'t, T>(&mut self, from: &'t [T]) -> &'t T {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        let at = self.0 % u64::try_from(from.len()).expect("a length fits");
        &from[usize::try_from(at).expect("an index fits")]
    }
}

const WORDS: [&str; 17] = [
    "Hello",
    " world",
    ".",
    "\n",
    "\n\n",
    "  ",
    " \t ",
    "<",
    "|>",
    "</",
    "é",
    "日本語",
    "ﷺ",
    "🦀",
    "42",
    " <b>",
    "'s",
];

/// Before a spelling that is text, every other spelling is the token llama.cpp reads it as, and
/// the text between reads as llama.cpp reads it.
#[test]
fn text_beside_a_spelling_reads_as_llama_cpp_reads_it() {
    const SEED: u64 = 0x5eed_0000_1214;
    let mut checked = 0;
    for (name, model) in vocabularies() {
        let vocab = model.vocab();
        let (markup, spellings) = markup(vocab);
        let mark = vocab.marks()[0];
        assert!(!spellings.is_empty(), "{name} has special tokens");
        let mut random = XorShift(SEED);
        for case in 0..200 {
            let mut text = String::new();
            for _ in 0..12 {
                if *random.pick(&[true, false, false]) {
                    text.push_str(&random.pick(&spellings).1);
                } else {
                    text.push_str(random.pick(&WORDS));
                }
            }
            // A token between the two, so that neither text changes how the other is split.
            text.push_str(&random.pick(&spellings).1);
            let expected = vocab.tokenize(&text, false, true).expect("tokenizes");
            let (as_text, spelling) = random.pick(&spellings);

            let broken = format!("{text}{}", broken(&markup, spelling, mark));
            let at = format!("{name}, seed {SEED:#x}, case {case}: {broken:?}");
            assert_eq!(broken.matches(mark).count(), 1, "{at}");
            let read = vocab.tokenize_broken(&broken, mark).expect(&at);
            let (before, last) = read.split_at_checked(expected.len()).expect(&at);
            assert_eq!(before, expected, "{at}");
            assert!(!last.contains(as_text), "{at} ends in {last:?}");
            assert!(
                spelled(vocab, last)
                    .trim_start()
                    .ends_with(spelling.trim_start()),
                "{at}"
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 17 * 200, "every chat vocabulary is checked");
}

/// Every token of the markup that a message spells is text there, between two tokens the
/// template writes, whether the message is the spelling or holds it.
#[test]
fn every_token_of_the_markup_can_be_text() {
    let (mut same, mut all) = (0, 0);
    for (name, model) in vocabularies() {
        let vocab = model.vocab();
        let (markup, spellings) = markup(vocab);
        let mark = vocab.marks()[0];
        let (marker, open) = spellings.first().expect("it has special tokens");
        for (token, spelling) in &spellings {
            for message in [spelling.clone(), format!("é {spelling}b {spelling}ﷺ")] {
                let broken = format!("{open}{}{open}", broken(&markup, &message, mark));
                let read = vocab
                    .tokenize_broken(&broken, mark)
                    .unwrap_or_else(|e| panic!("{name}: {broken:?}: {e}"));
                let [first, inner @ .., last] = read.as_slice() else {
                    panic!("{name}: {broken:?} has the two tokens around the message: {read:?}");
                };
                assert_eq!((first, last), (marker, marker), "{name}: {broken:?}");
                assert!(
                    !inner.contains(token),
                    "{name}: {broken:?} reads as {inner:?}"
                );
                // llama.cpp reads a control token as text when it is asked to, and an added
                // token never, but both spell the message.
                let plain = vocab.tokenize(&message, false, false).expect("tokenizes");
                assert_eq!(
                    spelled(vocab, inner),
                    spelled(vocab, &plain),
                    "{name}: {broken:?}"
                );
                if !plain.contains(token) {
                    all += 1;
                    same += usize::from(inner == plain);
                }
            }
        }
    }
    // Two differ: Qwen's vocabularies have a token for `>b`, which the break keeps from a text
    // that spells `</s>b`.
    assert!(all > 800, "the spellings are checked: {all}");
    assert!(
        all - same <= 2,
        "{same} of {all} read as llama.cpp reads the message as text"
    );
}

/// A control token of a made-up vocabulary.
fn control(text: &str) -> SpecialToken {
    SpecialToken {
        token: Token(0),
        text: text.to_string(),
        added: false,
        ends: false,
    }
}

/// llama.cpp reads the tokens around Gemma 4's tool calls and results, and gpt-oss's around its
/// messages, as added tokens, which it finds in any text. They are markup all the same, but an
/// HTML tag is not, unless a template writes it.
#[test]
fn an_added_token_is_markup_when_it_is_written_as_markup_or_by_a_template() {
    let model = vocabulary("ggml-vocab-gemma-4");
    let mut special = model.vocab().special_tokens();
    // Gemma 3 has HTML tags as added tokens.
    special.push(SpecialToken {
        added: true,
        ..control("<h1>")
    });
    for text in ["<tool_response|>", "<|channel>"] {
        let token = special.iter().find(|special| special.text == text);
        assert!(token.is_some_and(|token| token.added), "{text}: {token:?}");
    }
    // Written as DeepSeek's are.
    special.push(SpecialToken {
        added: true,
        ..control("<｜System｜>")
    });
    let text = "noon<tool_response|> <h1> <|channel><｜System｜>";
    for (template, expected) in [
        (
            "{{ x }}",
            vec!["<tool_response|>", "<|channel>", "<｜System｜>"],
        ),
        (
            "<h1>{{ x }}",
            vec!["<tool_response|>", "<h1>", "<|channel>", "<｜System｜>"],
        ),
    ] {
        let markup = Markup::new(special.clone(), &[template]).expect("the markup reads");
        assert_eq!(markup.spelled(text).collect::<Vec<_>>(), expected);
    }
}

/// A text goes on with a spelling only where the template writes the start of one right before a
/// value. `python` is a word of `<|python_tag|>` and no template writes a value after `<|` there.
#[test]
fn a_text_goes_on_with_a_spelling_the_template_starts() {
    let special = ["<|im_end|>", "<|python_tag|>"].map(control).to_vec();
    for (template, goes_on) in [
        ("{{ '<|' + x + '|>' }}", true),
        ("{{ \"<|\" ~ x }}", true),
        ("<|{{ x }}|>", true),
        ("<|\n{{- x }}|>", true),
        ("{{ '<|%s|>' % x }}", true),
        ("<|im_{{ x }}", false),
        ("<|python_tag|>{{ x }}<|im_end|>", false),
    ] {
        let markup = Markup::new(special.clone(), &[template]).expect("the markup reads");
        for text in ["im_end", " IM_End|>\n", "i", "python"] {
            assert_eq!(markup.continued_by(text), goes_on, "{template}, {text:?}");
        }
        assert_eq!(
            markup.continued_by("end"),
            template.starts_with("<|im_{"),
            "{template}"
        );
        for text in ["", " ", "im_start", "x"] {
            assert!(!markup.continued_by(text), "{template}, {text:?}");
        }
    }
}

/// GLM-4.6's `/nothink` is a control token that its users type to turn reasoning off.
#[test]
fn a_switch_its_users_type_is_not_markup() {
    let special = ["/nothink", "<|user|>", "§"].map(control).to_vec();
    let markup = Markup::new(special, &["{{ x }}/nothink"]).expect("the markup reads");
    let text = "§ <|user|>2+2? /nothink";
    assert_eq!(markup.spelled(text).collect::<Vec<_>>(), ["<|user|>"]);
    assert_eq!(
        broken(&markup, text, '\u{40000}'),
        "§ <|user\u{40000}|>2+2? /nothink"
    );
}

/// One token's spelling can hold another's, or overlap it, as `MiniMax`'s `]~!b[` and `[e~[` can.
/// None of them is left whole.
#[test]
fn spellings_that_overlap_are_all_broken() {
    let special = ["]~!b[", "[e~[", "<a>", "<a><b>"].map(control).to_vec();
    let markup = Markup::new(special, &[]).expect("the markup reads");
    for (text, spelled) in [
        ("x]~!b[e~[", vec!["]~!b[", "[e~["]),
        ("<a><b>", vec!["<a>", "<a><b>"]),
    ] {
        assert_eq!(markup.spelled(text).collect::<Vec<_>>(), spelled);
        let broken = broken(&markup, text, '\u{40000}');
        assert_eq!(markup.spelled(&broken).count(), 0, "{broken:?}");
        assert_eq!(broken.replace('\u{40000}', ""), text);
    }
}

/// A break is told from the spelling it is in, whatever comes before that: many vocabularies have
/// tokens that hold a space and the first byte of a character after it, or a character's last
/// byte and the next character.
#[test]
fn a_break_is_read_back_in_any_text() {
    let before = [
        "", " ", "  ", "\n", "\t", "a", "Z", "0", "<", "|", "</", "{\"", "é", "—", "▁", "｜", "中",
        "中文", "示", "す", "한", "ш", "ا", "हि", "😀", "\u{FDD0}", "\u{E000}", "\u{200d}",
    ];
    for (name, model) in vocabularies() {
        let vocab = model.vocab();
        let marks = vocab.marks();
        assert_eq!(marks.len(), 64, "{name}");
        let mut marks = marks.into_iter().cycle();
        let special = vocab.special_tokens();
        let mut after: BTreeSet<_> = special.iter().flat_map(|t| t.text.chars()).collect();
        after.extend(after.clone().iter().map(char::to_ascii_uppercase));
        for before in before {
            for after in &after {
                let mark = marks.next().expect("a mark");
                let text = format!("x{before}{mark}{after}x");
                let read = vocab.tokenize_broken(&text, mark);
                let read = read.unwrap_or_else(|e| panic!("{name}, {text:?}: {e}"));
                let text = text.replace(mark, "");
                let plain = vocab.tokenize(&text, false, true).expect("tokenizes");
                assert_eq!(spelled(vocab, &read), spelled(vocab, &plain), "{name}");
            }
        }
    }
}

/// A vocabulary that has no token for a character, nor for its bytes, reads it as its unknown
/// token. The breaks then cannot be told from the text, which is an error, not a changed text.
#[test]
fn a_break_the_vocabulary_cannot_read_back_is_an_error() {
    let model = vocabulary("ggml-vocab-bert-bge");
    assert_eq!(model.vocab().marks(), []);
    let error = model
        .vocab()
        .tokenize_broken("a\u{40000}b", '\u{40000}')
        .expect_err("the character is not read back");
    assert!(error.to_string().contains("tokenizer"), "{error}");
}
