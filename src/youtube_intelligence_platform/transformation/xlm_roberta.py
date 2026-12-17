"""Worker-side inference for Cardiff NLP's multilingual sentiment model."""

import re

MODEL = "cardiffnlp/twitter-xlm-roberta-base-sentiment"
REVISION = "f2f1202b1bdeb07342385c3f807f9c07cd8f5cf8"
MODEL_VERSION = f"{MODEL}@{REVISION}:v1"
LABELS = ("negative", "neutral", "positive")


def preprocess(text):
    # Follow the Cardiff model card while preserving emoji and punctuation.
    text = re.sub(r"(?<!\S)@\S+", "@user", text)
    return re.sub(r"https?://\S+", "http", text)


def make_predictor():
    # Spark caches this callable per Python worker. Never send weights
    # through the driver or load them once per comment.
    import torch
    from transformers import AutoModelForSequenceClassification, AutoTokenizer

    torch.set_num_threads(1)
    tokenizer = AutoTokenizer.from_pretrained(MODEL, revision=REVISION, use_fast=False)
    model = AutoModelForSequenceClassification.from_pretrained(
        MODEL, revision=REVISION, weights_only=True,
    ).eval()
    indices = [model.config.label2id[label] for label in LABELS]

    def predict(texts):
        inputs = tokenizer(
            [preprocess(text) for text in texts],
            padding=True, truncation=True, max_length=512, return_tensors="pt",
        )
        with torch.inference_mode():
            logits = model(**inputs).logits[:, indices]
            return torch.softmax(logits, dim=-1).cpu().numpy()

    return predict
