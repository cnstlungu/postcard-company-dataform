/**
 * Business rules the source data does not carry.
 *
 * The core layer stores what happened. These are the decisions about what it
 * means: which accounts are not customers, when the financial year turns over.
 * They live here once so the analytics layer cannot disagree with itself.
 */

// Internal QA accounts order through the live shop. Nothing marks them except
// the domain of their email. Mirrors TEST_EMAIL_DOMAIN in generator/generate.py.
const TEST_EMAIL_DOMAIN = "postcardco.test";

// The financial year starts on the first of this month and is named after the
// calendar year it ends in: with 10, FY2027 runs 1 Oct 2026 to 30 Sep 2027.
const FISCAL_YEAR_START_MONTH = 10;

// Shifting a date forward by this many months turns its calendar year and
// quarter into its fiscal year and quarter.
const FISCAL_SHIFT_MONTHS = (13 - FISCAL_YEAR_START_MONTH) % 12;

function isTestAccount(emailExpr) {
  return `ENDS_WITH(LOWER(${emailExpr}), '@${TEST_EMAIL_DOMAIN}')`;
}

function fiscalYear(dateExpr) {
  return `EXTRACT(YEAR FROM DATE_ADD(${dateExpr}, INTERVAL ${FISCAL_SHIFT_MONTHS} MONTH))`;
}

function fiscalQuarter(dateExpr) {
  return `EXTRACT(QUARTER FROM DATE_ADD(${dateExpr}, INTERVAL ${FISCAL_SHIFT_MONTHS} MONTH))`;
}

module.exports = {
  TEST_EMAIL_DOMAIN,
  FISCAL_YEAR_START_MONTH,
  isTestAccount,
  fiscalYear,
  fiscalQuarter,
};
