import { describe, expect, it } from "vitest";
import { CATCH_UP_RATE, liveCatchUpRate } from "../src/player/player.js";

describe("liveCatchUpRate", () => {
  const target = 1.5;

  it("keeps rate 1 in steady playback around the target, whatever the buffer does", () => {
    // Latency just above target, forward buffer hovering around 1 s.
    let rate = 1;
    for (const [latency, buffer] of [
      [1.6, 1.1],
      [1.7, 0.95],
      [1.55, 1.05],
      [2.3, 0.6],
      [1.8, 1.2],
    ] as const) {
      rate = liveCatchUpRate(rate, latency, target, buffer);
      expect(rate).toBe(1);
    }
  });

  it("catches up after a stall and stops near the target, without flipping", () => {
    let rate = liveCatchUpRate(1, 3.2, target, 1.1);
    expect(rate).toBe(CATCH_UP_RATE);
    const changes: number[] = [];
    for (const [latency, buffer] of [
      [3.0, 0.9],
      [2.6, 0.4],
      [2.2, 0.6],
      [1.9, 0.3],
      [1.7, 0.8],
    ] as const) {
      const next = liveCatchUpRate(rate, latency, target, buffer);
      if (next !== rate) changes.push(next);
      rate = next;
    }
    expect(changes).toEqual([1]);
    expect(rate).toBe(1);
  });

  it("stops catching up when the buffer runs low", () => {
    expect(liveCatchUpRate(CATCH_UP_RATE, 3, target, 0.2)).toBe(1);
    expect(liveCatchUpRate(1, 3, target, 0.4)).toBe(1);
  });

  it("keeps rate 1 without a target latency", () => {
    expect(liveCatchUpRate(1, 3, Number.NaN, 2)).toBe(1);
    expect(liveCatchUpRate(CATCH_UP_RATE, Number.NaN, target, 2)).toBe(1);
  });
});
