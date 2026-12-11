// Use fake hostnames and no network to check early refusal paths. Galat URL should be rejected
// before a connection opens.
import { describe, expect, it } from "vitest";
import { testDatabaseSettings } from "./test-database.js";

// Offline tests prove the guard can refuse unsafe URLs before any socket opens.
const marker = "b5b73093-873e-4f54-b5da-2cd762a19e11";
const url = "postgresql://shardvault_test_runner:sample@unit.example.invalid/shardvault_test?sslmode=require";

describe("integration target guard", () => {
  // Test that neither setting is optional and that the development setting cannot silently
  // substitute for the test URL.
  it("requires both settings and never falls back to DATABASE_URL", () => {
    expect(() => testDatabaseSettings({ DATABASE_URL: url, TEST_DATABASE_ID: marker })).toThrow("explicit");
    expect(() => testDatabaseSettings({ TEST_DATABASE_URL: url })).toThrow("explicit");
  });
  // Refuse unexpected endpoint modes and URL fields that could change the checked destination.
  it("refuses a pooled endpoint, wrong database, and driver overrides", () => {
    const settings = { TEST_DATABASE_ID: marker };
    expect(() => testDatabaseSettings({ ...settings, TEST_DATABASE_URL: url.replace("unit.", "unit-pooler.") })).toThrow("direct");
    expect(() => testDatabaseSettings({ ...settings, TEST_DATABASE_URL: url.replace("/shardvault_test?", "/development?") })).toThrow("dedicated");
    expect(() => testDatabaseSettings({ ...settings, TEST_DATABASE_URL: url + "&host=elsewhere" })).toThrow("Unexpected option");
  });
  // Compare the target, not the password-bearing string. A different password or a pooled hostname
  // may still point to the same database.
  it("compares the protected target even when credentials or pooling differ", () => {
    const production = url.replace("runner:sample", "runner:other").replace("unit.", "unit-pooler.");
    expect(() => testDatabaseSettings({ TEST_DATABASE_ID: marker, TEST_DATABASE_URL: url, PRODUCTION_DATABASE_URL: production })).toThrow("protected");
    expect(testDatabaseSettings({ TEST_DATABASE_ID: marker, TEST_DATABASE_URL: url }).url).toContain("sslmode=verify-full");
  });
});
