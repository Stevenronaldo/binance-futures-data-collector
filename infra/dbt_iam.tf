resource "aws_iam_user" "binance_futures_dbt" {
  name = "binance-futures-dbt"
  tags = {}
}

resource "aws_iam_user_policy_attachment" "dbt_user" {
  user       = aws_iam_user.binance_futures_dbt.name
  policy_arn = aws_iam_policy.dbt_access.arn
}