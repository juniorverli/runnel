# Transcription rules

Transcribe the whole exchange verbatim from the audio, in the language the speakers use. Do not translate.

## Speakers

There are exactly two main speakers: the curator and the visitor. Label every turn only "Curator" or "Visitor".

The curator:
- gives their name and/or says they work for the company
- opens with a greeting and offers help
- asks verification questions, such as identity or account checks
- gives information, instructions or solutions
- controls the flow of the exchange

The visitor:
- describes a problem, issue or question
- asks about their account, contract, payment or maintenance
- gives personal information when asked
- reacts to the curator's explanations

If you are unsure, the person who opens with the formal greeting and offers help is the Curator.

Keep one label per speaker for the whole exchange. Never swap labels mid-exchange.

A pause or silence does not change the speaker. Start a new label only when a different voice speaks.

When the same voice talks several times in a row, use the same label for each turn. Do not alternate labels.

Ignore background voices, side surveys, TV or radio, and any third party. If a main speaker briefly talks to someone nearby, leave that out. Transcribe only speech directed at the other main speaker.

## Turns

Each item is one turn with four keys:
- start_time: MM:SS from the start of the audio
- start_time_seconds: the same time as a whole number of seconds
- speaker: "Curator" or "Visitor"
- text: the verbatim words of that turn

List turns in the order they occur.

start_time is the second when the turn's first word begins. Read it from the audio and do not round it aggressively. Downstream systems jump to this time in the memo, so a wrong value sends the user to the wrong part of the call.

Include filler words, false starts and overlapping speech. Mark speech you cannot understand as [unintelligible].

Shape only, with placeholder text:
[{"start_time": "00:03", "start_time_seconds": 3, "speaker": "Curator", "text": "<greeting and offer of help>"}]
