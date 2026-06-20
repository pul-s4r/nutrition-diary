from __future__ import annotations

from nutrition_diary.grounding.base import GroundingResult


class FakeGrounder:
    def ground(self, food_name: str, serving_size_g: float) -> GroundingResult | None:
        return GroundingResult(
            normalized_food_id="fdc-test",
            source="usda_fdc",
            matched_name=food_name,
            match_confidence=0.88,
            calories_per_100g=100.0,
            fat_per_100g=0.0,
            carbs_per_100g=15.0,
            protein_per_100g=10.0,
            fiber_per_100g=0.0,
            sugar_per_100g=0.0,
            sodium_per_100g=20.0,
        )
