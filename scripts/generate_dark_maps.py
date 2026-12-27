#!/usr/bin/env python3
"""Generate transparent circuit images for dark backgrounds from local maps.

Requires Pillow. The original images remain available at their existing paths.
"""

import json
from pathlib import Path

from PIL import Image

ROOT = Path(__file__).resolve().parent.parent


def dark_map(image):
    source = image.convert("RGBA")
    has_alpha = source.getchannel("A").getextrema()[0] < 255
    pixels = []
    for r, g, b, a in source.getdata():
        if has_alpha:
            # Preserve coloured annotations on transparent PNGs.
            colour = (r, g, b) if max(r, g, b) - min(r, g, b) > 45 else (225, 228, 235)
            pixels.append((*colour, a))
            continue
        peak = max(r, g, b)
        if peak <= 8:
            pixels.append((225, 228, 235, 0))
        elif peak >= 70 and peak - min(r, g, b) > 45:
            # Retain the coloured annotations on the circuit maps.
            pixels.append((r, g, b, 255))
        else:
            # Lift the dark track surface and fade the black background.
            opacity = min(255, (peak - 8) * 14)
            pixels.append((225, 228, 235, opacity))
    result = Image.new("RGBA", source.size)
    result.putdata(pixels)
    return result


def main():
    circuits = json.loads((ROOT / "circuits.json").read_text())["circuits"]
    destination = ROOT / "maps" / "dark"
    destination.mkdir(parents=True, exist_ok=True)
    for circuit in circuits:
        source = ROOT / (circuit.get("map_svg") or "")
        if not source.is_file():
            raise FileNotFoundError(f"Missing map for {circuit['id']}: {source}")
        with Image.open(source) as image:
            dark_map(image).save(destination / f"{circuit['id']}.png", optimize=True)


if __name__ == "__main__":
    main()
