import {
  ApiKeyInvalidError,
  BillingAccountNotLinkedError,
  InsufficientCreditsError,
  PermissionRequiredError,
  type BeamWarning
} from "@beam-network/sdk";

export function refusalText(error: unknown): string | null {
  if (error instanceof InsufficientCreditsError) {
    const required = error.creditsRequired === null ? null : formatCredits(error.creditsRequired);
    const available = error.creditsAvailable === null ? null : formatCredits(error.creditsAvailable);
    const amounts = required !== null && available !== null
      ? `needs ${required} credits, ${available} available`
      : required !== null
        ? `needs ${required} credits`
        : available !== null
          ? `${available} credits available`
          : error.message;
    return `insufficient_credits: ${amounts}${error.reason ? ` (${error.reason})` : ""}`;
  }
  if (error instanceof PermissionRequiredError) {
    return `permission_required: ${error.permission ? `the API key lacks ${error.permission}` : error.message}`;
  }
  if (error instanceof BillingAccountNotLinkedError || error instanceof ApiKeyInvalidError) {
    return `${error.code}: ${error.message}`;
  }
  return null;
}

export function warningText(warning: BeamWarning): string {
  return `Warning: ${warning.code}: ${warning.message}`;
}

function formatCredits(credits: number): string {
  return String(Number(credits.toFixed(2)));
}
