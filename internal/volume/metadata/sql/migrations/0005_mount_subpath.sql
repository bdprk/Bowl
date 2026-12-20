ALTER TABLE volume.mounts
    ADD COLUMN subpath TEXT NOT NULL DEFAULT '/';
