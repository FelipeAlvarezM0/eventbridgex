package com.felipealvarez.platform.eventbridgex.api;

import jakarta.validation.constraints.NotEmpty;
import java.util.List;
import java.util.UUID;

public record AdminDlqRetryRequest(@NotEmpty List<UUID> ids) {
}
