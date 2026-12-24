from . import datasources
import logging
import statbotics

logger = logging.getLogger(__name__)

class StatboticsDatasource:
    sb = statbotics.Statbotics()

    class SBCurrentEstimatedScoreSupplier(datasources.CurrentEstimatedScoreSupplier):
        
        sb: statbotics.Statbotics

        def __init__(self, sb: statbotics.Statbotics):
            super().__init__()
            self.sb = sb

        def get_event_oprs(self, event_key: str):
            return { s["team"]: round(s["epa"]["total_points"]["mean"], 1)
                for s in self.sb.get_team_events(event=event_key, limit=1000, fields=["team", "epa"]) }

    class SBMatchPredictionSupplier(datasources.MatchPredictionSupplier):
        sb: statbotics.Statbotics

        def __init__(self, sb: statbotics.Statbotics):
            super().__init__()
            self.sb = sb

        def get_match_preds(self, event_key: str):
            matches = self.sb.get_matches(event=event_key)
            return {
                match["key"]: datasources.MatchPrediction(
                    match["winner"],
                    match["red_win_prob"],
                    match["red_Score"],
                    match["score_Blue"],
                    round(sum(match[x] for x in match if ("red" in x and "rp" in x)), 2),
                    round(sum(match[x] for x in match if ("blue" in x and "rp" in x)), 2)
                ) for match in matches
            }