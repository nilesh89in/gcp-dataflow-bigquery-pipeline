param(
    [ValidateRange(1, 100)]
    [int]$Count = 5,

    [switch]$Publish
)

$ErrorActionPreference = 'Stop'
$topic = 'projects/com-centralreports-cug01-dev/topics/ly185009'

if ($Publish) {
    $token = & gcloud auth print-access-token
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($token)) {
        throw 'Could not obtain an access token from the active gcloud account.'
    }
    $headers = @{ Authorization = "Bearer $token" }
}

$published = 0
for ($i = 1; $i -le $Count; $i++) {
    $id = [guid]::NewGuid().ToString()
    $transaction = [ordered]@{
        id = "synthetic-$id"
        modelVersion = 1
        transactionNumber = "synthetic-$id"
        TransactionDateTime = @{
            dateTime = [datetime]::UtcNow.ToString("yyyy-MM-dd'T'HH:mm:ss.fff'Z'", [cultureinfo]::InvariantCulture)
            originalOffset = '+00:00'
        }
        touchPointId = 'SYNTHETIC-POS'
        isTrainingMode = $true
        tlog = @{
            receiptId = "synthetic-receipt-$id"
            transactionType = 'Sale'
            totals = @{
                grossAmount = @{ amount = 20.00 }
                discountAmount = @{ amount = 3.00 }
                netAmount = @{ amount = 17.00 }
                grandAmount = @{ amount = 17.00 }
                itemCount = 2
            }
            items = @(
                @{
                    id = 'synthetic-line-1'
                    productId = 'SYNTHETIC-SKU'
                    productName = 'Synthetic product'
                    quantity = @{ quantity = 2; unitOfMeasurement = 'EA' }
                    regularUnitPrice = @{ amount = 10.00 }
                    extendedAmount = @{ amount = 20.00 }
                    actualAmount = @{ amount = 18.00 }
                    itemDiscounts = @(
                        @{
                            id = 'synthetic-item-discount'
                            name = 'Synthetic item promotion'
                            discountType = 'Promotion'
                            amount = @{ amount = 2.00 }
                        }
                    )
                }
            )
            transactionDiscounts = @(
                @{
                    id = 'synthetic-transaction-discount'
                    name = 'Synthetic basket promotion'
                    discountType = 'Promotion'
                    amount = @{ amount = 1.00 }
                }
            )
        }
    }
    $json = ConvertTo-Json -InputObject $transaction -Depth 10 -Compress

    if (-not $Publish) {
        Write-Output $json
        continue
    }

    $data = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes($json))
    $body = ConvertTo-Json -InputObject @{ messages = @(@{ data = $data }) } -Depth 4 -Compress
    try {
        $result = Invoke-RestMethod -Method Post `
            -Uri "https://pubsub.googleapis.com/v1/${topic}:publish" `
            -Headers $headers -ContentType 'application/json; charset=utf-8' -Body $body
    }
    catch {
        throw "Publish failed after $published confirmed messages. The last request's outcome may be unknown. $($_.Exception.Message)"
    }
    if (-not $result.messageIds -or $result.messageIds.Count -ne 1) {
        throw "Unexpected Pub/Sub response after $published confirmed messages; the last request's outcome is unknown."
    }
    $published++
    Write-Output "Published $($transaction.id): $($result.messageIds[0])"
}
