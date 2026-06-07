import { describe, test, expect } from "bun:test";

// Pure helpers exported for testing
import { extractReactionDirective, larkSessionId } from "../commands/lark";

describe("larkSessionId", () => {
  test("prefixes with lark: to avoid colliding with Discord/Slack keys", () => {
    expect(larkSessionId("oc_abc")).toBe("lark:oc_abc");
  });

  test("different chats produce distinct keys", () => {
    const a = larkSessionId("oc_111");
    const b = larkSessionId("oc_222");
    expect(a).not.toBe(b);
    const set = new Set([a]);
    expect(set.has(a)).toBe(true);
    expect(set.has(b)).toBe(false);
  });

  test("never collides with a Slack thread key for the same id", () => {
    // Slack keys are "slk:..."; Lark keys are "lark:..."
    expect(larkSessionId("X")).not.toBe(`slk:X`);
  });
});

describe("extractReactionDirective", () => {
  test("extracts emoji and strips tag", () => {
    const { cleanedText, reactionEmoji } = extractReactionDirective("Nice! [react:thumbsup] done");
    expect(reactionEmoji).toBe("thumbsup");
    expect(cleanedText).not.toContain("[react:");
    expect(cleanedText).toContain("Nice!");
    expect(cleanedText).toContain("done");
  });

  test("returns null emoji when no directive present", () => {
    const { cleanedText, reactionEmoji } = extractReactionDirective("just a plain reply");
    expect(reactionEmoji).toBeNull();
    expect(cleanedText).toBe("just a plain reply");
  });

  test("keeps only the first emoji when multiple are given", () => {
    const { reactionEmoji } = extractReactionDirective("[react:tada] hi [react:eyes]");
    expect(reactionEmoji).toBe("tada");
  });

  test("collapses the blank lines left behind by stripped directives", () => {
    const { cleanedText } = extractReactionDirective("line1\n[react:ok]\n\n\nline2");
    expect(cleanedText).not.toContain("[react:");
    expect(cleanedText).not.toMatch(/\n{3,}/);
  });
});
