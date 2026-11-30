-- What the web chat showed for a message (text segments, decided approval cards, tools that ran, a stop),
-- written by finance-web's chat router and read back for the conversation after a reload. NULL for other channels.
ALTER TABLE bot_chat_messages ADD COLUMN display_json TEXT;
